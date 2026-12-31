package com.mall.coupon.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

@Component
@Profile("direct-wallet-trial")
final class DirectCouponWallet {
    private static final Pattern SINGLE_MYSQL = Pattern.compile(
            "jdbc:mysql://(?:[a-zA-Z0-9._-]+|\\[[a-fA-F0-9:]+\\])(?::[0-9]+)?/[^/?#]+(?:\\?.*)?");
    private static final String LOCK = "SELECT * FROM coupon_template WHERE id=? AND direct_wallet=1 FOR UPDATE";
    private static final String HISTORY = "SELECT user_id,request_key,id,merchant_id FROM user_coupon WHERE template_id=? AND user_id IN ";
    private static final String ISSUE = "UPDATE coupon_template SET received=received+?,update_time=NOW() "
            + "WHERE id=? AND direct_wallet=1 AND received+?<=total";
    private static final String INSERT = "INSERT INTO user_coupon (id,user_id,template_id,merchant_id,request_key,"
            + "coupon_name,type,discount_value,max_discount_amount,threshold,target,product_code,status,"
            + "expire_time,create_time,update_time) VALUES ";
    private static final String ROW = "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
    private static final BeanPropertyRowMapper<CouponTemplate> TEMPLATE = BeanPropertyRowMapper.newInstance(CouponTemplate.class);

    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final CouponIssueTransactions transactions;
    private final IdGenerator ids;
    private final UserCouponCacheService cache;
    private final Counter rows;
    private final Counter batches;
    private final Counter evictionFailures;

    DirectCouponWallet(DataSource source, CouponIssueTransactions transactions, IdGenerator ids,
                       UserCouponCacheService cache, MeterRegistry registry) {
        this.source = singleMysql(source);
        this.jdbc = new JdbcTemplate(source);
        this.transactions = transactions;
        this.ids = ids;
        this.cache = cache;
        rows = registry.counter("mall.coupon.direct.wallet.rows");
        batches = registry.counter("mall.coupon.direct.wallet.batches");
        evictionFailures = registry.counter("mall.coupon.direct.wallet.eviction.failures");
    }

    static HikariDataSource singleMysql(DataSource source) {
        if (!(source instanceof HikariDataSource pool) || !CouponBatchJdbc.supported(source)
                || pool.getDataSourceJNDI() != null || !SINGLE_MYSQL.matcher(pool.getJdbcUrl()).matches()
                || pool.getDriverClassName() != null && !"com.mysql.cj.jdbc.Driver".equals(pool.getDriverClassName())) {
            throw new IllegalArgumentException("Direct issuance requires a single MySQL pool");
        }
        return pool;
    }

    CouponClaimReceipt lookup(long template, long buyer, String key) {
        var found = jdbc.query("SELECT id FROM user_coupon WHERE template_id=? AND user_id=? AND request_key=?",
                (rs, index) -> CouponClaimReceipt.of(rs.getLong("id"), true), template, buyer, key);
        if (found.size() > 1) {
            throw new DataIntegrityViolationException("Duplicate direct claim");
        }
        return found.isEmpty() ? null : found.get(0);
    }

    List<Outcome> accept(long template, List<Request> requests) {
        if (requests.isEmpty()) {
            return List.of();
        }
        var buyers = requests.stream().map(Request::buyer).distinct().toList();
        var results = transactions.commit(() -> grant(template, requests, buyers));
        var issued = results.stream().map(Outcome::acceptance).filter(a -> a != null && a.created())
                .map(a -> a.issue().userId()).toList();
        if (!issued.isEmpty()) {
            increment(rows, issued.size());
            increment(batches, 1);
            try {
                cache.evictIssuedWallets(issued.stream().distinct().toList());
            } catch (RuntimeException failed) {
                increment(evictionFailures, 1);
            }
        }
        return results;
    }

    private static void increment(Counter counter, int amount) {
        try {
            counter.increment(amount);
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private List<Outcome> grant(long template, List<Request> requests, List<Long> buyers) {
        CouponBatchJdbc.requireTransaction(source);
        var current = lock(template);
        var previous = new HashMap<RequestKey, Outcome>();
        var owned = new HashMap<Long, Long>();
        readHistory(template, buyers, previous, owned);
        var results = new ArrayList<Outcome>(requests.size());
        var writes = new ArrayList<Insert>();
        var now = LocalDateTime.now();
        for (var request : requests) {
            var key = new RequestKey(request.buyer(), request.key());
            var known = previous.get(key);
            if (known != null) {
                results.add(known);
                continue;
            }
            long count = owned.getOrDefault(request.buyer(), 0L);
            var reason = rejected(current, now, writes.size(), count);
            if (reason != null) {
                var denied = new Outcome(null, new BizException(reason));
                previous.put(key, denied);
                results.add(denied);
                continue;
            }
            var message = CouponIssueSnapshot.create(current, request.buyer(), ids.nextId(), now.withNano(0), request.traceId());
            var issue = new CouponIssue(message.getId(), template, request.buyer(), message.getMerchantId(), key.key(),
                    count + 1, null, message.getOriginTraceId(), 0, true);
            writes.add(new Insert(message, key.key()));
            results.add(new Outcome(new Acceptance(issue, true), null));
            previous.put(key, replay(issue));
            owned.put(request.buyer(), count + 1);
        }
        if (!writes.isEmpty()) {
            save(template, writes);
        }
        return List.copyOf(results);
    }

    private CouponTemplate lock(long template) {
        var matches = jdbc.query(LOCK, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            statement.setLong(1, template);
        }, TEMPLATE);
        if (matches.isEmpty()) {
            throw new BizException(ResultCode.COUPON_TEMPLATE_NOT_FOUND);
        }
        return matches.get(0);
    }

    private void readHistory(long template, List<Long> buyers, Map<RequestKey, Outcome> previous, Map<Long, Long> owned) {
        String sql = HISTORY + "(?" + ",?".repeat(buyers.size() - 1) + ")";
        jdbc.query(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            statement.setLong(1, template);
            int index = 2;
            for (long buyer : buyers) {
                statement.setLong(index++, buyer);
            }
        }, row -> {
            long user = row.getLong("user_id");
            String key = row.getString("request_key");
            var issue = new CouponIssue(row.getLong("id"), template, user, row.getObject("merchant_id", Long.class),
                    key, 0, null, null, 0, true);
            if (key == null || previous.put(new RequestKey(user, key), replay(issue)) != null) {
                throw new DataIntegrityViolationException("Invalid direct wallet identity");
            }
            owned.merge(user, 1L, Long::sum);
        });
    }

    private static Outcome replay(CouponIssue issue) {
        return new Outcome(new Acceptance(issue, false), null);
    }

    private static ResultCode rejected(CouponTemplate template, LocalDateTime now, int reserved, long owned) {
        if (template.getStatus() == CouponEnums.TEMPLATE_ENDED || !now.isBefore(template.getEndTime())) {
            return ResultCode.COUPON_ENDED;
        }
        if (template.getStatus() != CouponEnums.TEMPLATE_ACTIVE || now.isBefore(template.getStartTime())) {
            return ResultCode.COUPON_NOT_STARTED;
        }
        if ((long) template.getReceived() + reserved >= template.getTotal()) {
            return ResultCode.COUPON_SOLD_OUT;
        }
        return owned >= template.getPerUserLimit() ? ResultCode.COUPON_LIMIT_EXCEEDED : null;
    }

    private void save(long template, List<Insert> writes) {
        int count = writes.size();
        int updated = jdbc.update(ISSUE, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            statement.setInt(1, count);
            statement.setLong(2, template);
            statement.setInt(3, count);
        });
        if (updated != 1) {
            throw new DataIntegrityViolationException("Direct issuance exceeds template quota");
        }
        int inserted = insertRows(jdbc, source, writes, false);
        if (inserted != count) {
            throw new DataIntegrityViolationException("Incomplete direct issuance");
        }
    }

    static int insertRows(JdbcTemplate jdbc, DataSource source, List<Insert> writes, boolean replayable) {
        String insert = INSERT + ROW + ("," + ROW).repeat(writes.size() - 1);
        if (replayable) {
            insert += " ON DUPLICATE KEY UPDATE id=user_coupon.id";
        }
        return jdbc.update(insert, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            int index = 1;
            for (var write : writes) {
                index = write.bind(statement, index);
            }
        });
    }

    record Insert(CouponClaimMessage message, String key) {
        int bind(PreparedStatement statement, int index) throws SQLException {
            statement.setLong(index++, message.getId());
            statement.setLong(index++, message.getUserId());
            statement.setLong(index++, message.getTemplateId());
            statement.setObject(index++, message.getMerchantId());
            statement.setString(index++, key);
            statement.setString(index++, message.getCouponName());
            statement.setObject(index++, message.getType());
            statement.setBigDecimal(index++, message.getDiscountValue());
            statement.setBigDecimal(index++, message.getMaxDiscountAmount());
            statement.setBigDecimal(index++, message.getThreshold());
            statement.setObject(index++, message.getTarget());
            statement.setString(index++, message.getProductCode());
            statement.setInt(index++, message.getStatus());
            statement.setObject(index++, message.getExpireTime());
            statement.setObject(index++, message.getCreateTime());
            statement.setObject(index++, message.getUpdateTime());
            return index;
        }
    }
}
