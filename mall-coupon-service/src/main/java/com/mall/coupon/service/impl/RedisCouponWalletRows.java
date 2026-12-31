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
        String sql = "SELECT id,user_id,request_key,merchant_id FROM user_coupon WHERE template_id=? "
                + "AND (user_id,request_key) IN ((?,?)" + ",(?,?)".repeat(keys.size() - 1) + ")";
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

    CouponClaimReceipt confirmExpiry(CouponTemplate template, Grant grant) {
        var snapshot = CouponIssueSnapshot.create(template, grant.buyer(), grant.id(), grant.allocatedAt());
        return transactions.commit(() -> {
            CouponBatchJdbc.requireTransaction(source);
            var saved = jdbc.query("""
                    SELECT * FROM user_coupon
                    WHERE id=? OR (template_id=? AND user_id=? AND request_key=?)
                    FOR UPDATE
                    """, (result, index) -> new Persisted(WALLET.mapRow(result, index), result.getString("request_key"), null),
                    grant.id(), template.getId(), grant.buyer(), grant.key());
            if (!saved.isEmpty()) {
                if (saved.size() != 1 || !grant.key().equals(saved.get(0).key())) {
                    throw new DataIntegrityViolationException("Redis coupon expiry key conflict");
                }
                CouponIssueSnapshot.verify(snapshot, saved.get(0).wallet());
                return CouponClaimReceipt.of(grant.id(), true);
            }
            var checkedAt = Objects.requireNonNull(jdbc.queryForObject("SELECT CURRENT_TIMESTAMP(6)", LocalDateTime.class));
            return snapshot.getExpireTime().isAfter(checkedAt)
                    ? CouponClaimReceipt.of(grant.id(), false)
                    : CouponClaimReceipt.expiredUndelivered(grant.id());
        });
    }

    void persist(CouponTemplate template, List<Grant> grants) {
        var writes = grants.stream().sorted(Comparator.comparingLong(Grant::id))
                .map(grant -> new Insert(CouponIssueSnapshot.create(
                        template, grant.buyer(), grant.id(), grant.allocatedAt()), grant.key())).toList();
        transactions.commit(() -> {
            CouponBatchJdbc.requireTransaction(source);
            DirectCouponWallet.insertRows(jdbc, source, writes, true);
            verify(writes);
            return null;
        });
    }

    private void verify(List<Insert> writes) {
        String sql = "SELECT user_coupon.*, CURRENT_TIMESTAMP(6) AS checked_at FROM user_coupon WHERE id IN (?"
                + ",?".repeat(writes.size() - 1) + ") FOR UPDATE";
        var rows = jdbc.query(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            for (int index = 0; index < writes.size(); index++) {
                statement.setLong(index + 1, writes.get(index).message().getId());
            }
        }, (result, index) -> new Persisted(WALLET.mapRow(result, index), result.getString("request_key"),
                result.getObject("checked_at", LocalDateTime.class)));
        var byId = rows.stream().collect(Collectors.toMap(row -> row.wallet().getId(), Function.identity()));
        for (var write : writes) {
            var row = byId.get(write.message().getId());
            if (row == null || !write.key().equals(row.key())) {
                throw new DataIntegrityViolationException("Redis coupon wallet key conflict");
            }
            CouponIssueSnapshot.verify(write.message(), row.wallet());
            if (!write.message().getExpireTime().isAfter(row.checkedAt())) {
                throw new DeadlineReached();
            }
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

    private record Persisted(UserCoupon wallet, String key, LocalDateTime checkedAt) { }
}
