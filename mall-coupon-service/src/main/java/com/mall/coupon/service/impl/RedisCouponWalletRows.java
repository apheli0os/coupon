package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.service.impl.DirectCouponWallet.Insert;
import com.mall.coupon.service.impl.RedisCouponGrants.Grant;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
@Profile("redis-wallet-trial")
final class RedisCouponWalletRows {
    private static final BeanPropertyRowMapper<UserCoupon> WALLET = BeanPropertyRowMapper.newInstance(UserCoupon.class);

    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final CouponIssueTransactions transactions;

    RedisCouponWalletRows(DataSource source, CouponIssueTransactions transactions) {
        this.source = DirectCouponWallet.singleMysql(source);
        this.jdbc = new JdbcTemplate(source);
        this.transactions = transactions;
    }

    CouponClaimReceipt lookup(CouponTemplate template, long buyer, String key) {
        var rows = jdbc.query("""
                SELECT id, merchant_id FROM user_coupon
                WHERE template_id=? AND user_id=? AND request_key=?
                """, (result, index) -> walletRow(result), template.getId(), buyer, key);
        if (rows.size() > 1) {
            throw new DataIntegrityViolationException("Duplicate Redis coupon wallet identity");
        }
        return rows.isEmpty() ? null : rows.get(0).receipt(template, null);
    }

    Map<RequestKey, WalletRow> lookup(CouponTemplate template, List<RequestKey> keys) {
        return lookup(template, keys, false);
    }

    private Map<RequestKey, WalletRow> lookup(CouponTemplate template, List<RequestKey> keys, boolean lock) {
        String sql = "SELECT id,user_id,request_key,merchant_id FROM user_coupon WHERE template_id=? "
                + "AND (user_id,request_key) IN ((?,?)" + ",(?,?)".repeat(keys.size() - 1) + ")" + (lock ? " FOR UPDATE" : "");
        var committed = jdbc.query(sql, statement -> {
            statement.setLong(1, template.getId());
            int index = 2;
            for (var key : keys) {
                statement.setLong(index++, key.buyer());
                statement.setString(index++, key.key());
            }
        }, (result, index) -> Map.entry(new RequestKey(result.getLong("user_id"), result.getString("request_key")),
                walletRow(result)));
        return committed.stream().collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private static WalletRow walletRow(ResultSet result) throws SQLException {
        return new WalletRow(result.getLong("id"), result.getObject("merchant_id", Long.class));
    }

    void persist(CouponTemplate template, List<Grant> grants) {
        var writes = grants.stream().sorted(Comparator.comparingLong(Grant::id))
                .map(grant -> new Insert(CouponIssueSnapshot.create(
                        template, grant.buyer(), grant.id(), grant.allocatedAt()), grant.key())).toList();
        var deadline = writes.stream().map(write -> write.message().getExpireTime()).min(LocalDateTime::compareTo).orElseThrow();
        transactions.commit(() -> {
            CouponBatchJdbc.requireTransaction(source);
            DirectCouponWallet.insertRows(jdbc, source, writes);
            if (!deadline.isAfter(databaseTime())) {
                throw new DeadlineReached();
            }
            return null;
        });
    }

    private LocalDateTime databaseTime() {
        return Objects.requireNonNull(jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", LocalDateTime.class));
    }

    CouponClaimReceipt confirmExpiry(CouponTemplate template, Grant grant) {
        return inspect(template, List.of(grant)).receipt(template, grant);
    }

    WalletCheck inspect(CouponTemplate template, List<Grant> grants) {
        String sql = "SELECT * FROM user_coupon WHERE id IN (?" + ",?".repeat(grants.size() - 1) + ") FOR UPDATE";
        return transactions.commit(() -> {
            CouponBatchJdbc.requireTransaction(source);
            var saved = jdbc.query(sql, statement -> {
                CouponBatchJdbc.requireBound(source, statement);
                for (int i = 0; i < grants.size(); i++) {
                    statement.setLong(i + 1, grants.get(i).id());
                }
            }, WALLET);
            var owners = lookup(template, grants.stream().map(Grant::identity).toList(), true);
            var byId = saved.stream().collect(Collectors.toUnmodifiableMap(UserCoupon::getId, Function.identity()));
            return new WalletCheck(byId, owners, databaseTime());
        });
    }

    record WalletCheck(Map<Long, UserCoupon> byId, Map<RequestKey, WalletRow> owners, LocalDateTime checkedAt) {
        CouponClaimReceipt receipt(CouponTemplate template, Grant grant) {
            var row = byId.get(grant.id());
            var owner = owners.get(grant.identity());
            var expected = CouponIssueSnapshot.create(template, grant.buyer(), grant.id(), grant.allocatedAt());
            if (row == null && owner == null) {
                return expected.getExpireTime().isAfter(checkedAt)
                        ? CouponClaimReceipt.of(grant.id(), false) : CouponClaimReceipt.expiredUndelivered(grant.id());
            }
            if (owner == null || owner.id() != grant.id()) {
                throw new DataIntegrityViolationException("Redis coupon wallet key conflict");
            }
            CouponIssueSnapshot.verify(expected, row);
            return owner.receipt(template, grant);
        }
    }

    record WalletRow(long id, Long merchantId) {
        CouponClaimReceipt receipt(CouponTemplate template, Grant grant) {
            if (!Objects.equals(template.getMerchantId(), merchantId) || grant != null && id != grant.id()) {
                throw new DataIntegrityViolationException("Redis coupon wallet differs from original allocation");
            }
            return CouponClaimReceipt.of(id, true);
        }
    }

    static final class DeadlineReached extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
