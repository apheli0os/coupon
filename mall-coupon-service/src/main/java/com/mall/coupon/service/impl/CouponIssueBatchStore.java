package com.mall.coupon.service.impl;

import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.util.List;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.prepared-ledger", havingValue = "true")
final class CouponIssueBatchStore {
    private static final String READ = "SELECT claim_id,template_id,user_id,merchant_id,request_key,user_ordinal,"
            + "payload,trace_id,attempts,(delivered_at IS NOT NULL) AS delivered FROM coupon_claim_issue "
            + "WHERE template_id=? AND (";
    private static final String KEY = "(user_id=? AND request_key=?)";
    private static final String INSERT = "INSERT INTO coupon_claim_issue (claim_id,template_id,user_id,merchant_id,"
            + "request_key,user_ordinal,payload,trace_id,retry_at) VALUES ";
    private static final String ROW = "(?,?,?,?,?,?,?,?,TIMESTAMPADD(SECOND,5,CURRENT_TIMESTAMP(3)))";
    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final Counter lookups;
    private final Counter inserts;

    CouponIssueBatchStore(DataSource source, MeterRegistry registry) {
        this.source = source;
        jdbc = new JdbcTemplate(source);
        lookups = registry.counter("mall.coupon.issue.ledger.lookups");
        inserts = registry.counter("mall.coupon.issue.ledger.inserts");
        registry.gauge("mall.coupon.issue.ledger.prepared", this, store -> store.enabled() ? 1 : 0);
    }

    boolean enabled() {
        return CouponBatchJdbc.supported(source);
    }

    List<CouponIssue> find(long template, List<RequestKey> requests) {
        if (!enabled() || requests.isEmpty()) {
            throw new IllegalArgumentException("Expected a nonempty MySQL coupon lookup");
        }
        boolean transactional = TransactionSynchronizationManager.isActualTransactionActive();
        if (transactional) {
            CouponBatchJdbc.requireTransaction(source);
        }
        String sql = READ + KEY + (" OR " + KEY).repeat(requests.size() - 1) + ")";
        var matches = jdbc.query(sql, statement -> {
            if (transactional) {
                CouponBatchJdbc.requireBound(source, statement);
            }
            statement.setLong(1, template);
            int index = 2;
            for (var request : requests) {
                statement.setLong(index++, request.buyer());
                statement.setString(index++, request.key());
            }
        }, (rs, index) -> new CouponIssue(rs.getLong("claim_id"), rs.getLong("template_id"),
                rs.getLong("user_id"), rs.getObject("merchant_id", Long.class), rs.getString("request_key"),
                rs.getLong("user_ordinal"), rs.getString("payload"), rs.getString("trace_id"), rs.getInt("attempts"),
                rs.getBoolean("delivered")));
        lookups.increment(requests.size());
        return matches;
    }

    int insert(List<CouponIssue> rows) {
        if (!enabled() || rows.isEmpty()) {
            throw new IllegalArgumentException("Expected a nonempty MySQL coupon batch");
        }
        CouponBatchJdbc.requireTransaction(source);
        String sql = INSERT + ROW + ("," + ROW).repeat(rows.size() - 1);
        int affected = jdbc.update(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            int index = 1;
            for (var row : rows) {
                statement.setLong(index++, row.claimId());
                statement.setLong(index++, row.templateId());
                statement.setLong(index++, row.userId());
                statement.setObject(index++, row.merchantId());
                statement.setString(index++, row.requestKey());
                statement.setLong(index++, row.userOrdinal());
                statement.setString(index++, row.payload());
                statement.setString(index++, row.traceId());
            }
        });
        inserts.increment(rows.size());
        return affected;
    }
}
