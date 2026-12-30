package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponIssueMapper.BatchQuota;
import com.mall.coupon.mapper.CouponIssueMapper.Position;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

@Component
@ConditionalOnProperty(name = "mall.coupon.issue.prepared-ledger", havingValue = "true")
final class CouponIssueBatchStore {
    record BucketView(CouponTemplate template, boolean history, boolean walletHistory) {
        BucketView(CouponTemplate template, boolean history) {
            this(template, history, false);
        }
    }

    private static final Pattern SINGLE_MYSQL = Pattern.compile(
            "jdbc:mysql://(?:[a-zA-Z0-9._-]+|\\[[a-fA-F0-9:]+\\])(?::[0-9]+)?/[^/?#]+(?:\\?.*)?");
    private static final String BUCKET_VIEW = "SELECT t.id,t.merchant_id,t.name,t.type,t.discount_value,"
            + "t.max_discount_amount,t.threshold,t.target,t.product_code,t.total,t.received,t.per_user_limit,"
            + "t.valid_days,t.start_time,t.end_time,t.status,t.create_time,t.update_time,"
            + "EXISTS (SELECT 1 FROM coupon_claim_issue WHERE template_id=? AND user_id IN ";
    private static final String WALLET_EXISTS = ",EXISTS (SELECT 1 FROM user_coupon WHERE template_id=? AND user_id IN ";
    private static final String SELECT = "SELECT " + CouponIssueMapper.FIELDS + " FROM coupon_claim_issue WHERE ";
    private static final String READ = SELECT + "template_id=? AND (";
    private static final String KEY = "(user_id=? AND request_key=?)";
    private static final String WALLET = "SELECT user_id,COUNT(*) AS owned FROM user_coupon WHERE template_id=? AND user_id IN ";
    private static final String HISTORY = " GROUP BY user_id UNION ALL SELECT NULL,0 FROM DUAL WHERE EXISTS "
            + "(SELECT 1 FROM coupon_claim_issue WHERE template_id=? AND user_id IN ";
    private static final String QUOTA = "SELECT NULL AS user_id,NULL AS last_ordinal,COUNT(*) AS pending "
            + "FROM coupon_claim_issue WHERE template_id=? AND delivered_at IS NULL "
            + "UNION ALL SELECT user_id,MAX(user_ordinal),NULL FROM coupon_claim_issue "
            + "WHERE template_id=? AND user_id IN ";
    private static final String CONFIRM = "UPDATE coupon_claim_issue SET delivered_at=CURRENT_TIMESTAMP(3),"
            + "retry_at=NULL,last_failure=NULL";
    private static final String CONFIRM_PENDING = " WHERE template_id=? AND delivered_at IS NULL "
            + "AND accepted_at<=CURRENT_TIMESTAMP(3) AND claim_id IN ";
    private static final String INSERT = "INSERT INTO coupon_claim_issue (claim_id,template_id,user_id,merchant_id,"
            + "request_key,user_ordinal,payload,trace_id,retry_at) VALUES ";
    private static final String ROW = "(?,?,?,?,?,?,?,?,TIMESTAMPADD(SECOND,5,CURRENT_TIMESTAMP(3)))";
    private static final String BUCKET_POSITIONS = "SELECT user_id, MAX(user_ordinal) AS ordinal_value "
            + "FROM coupon_claim_issue WHERE template_id=? AND user_id IN ";
    private static final int SQL_CACHE_LIMIT = 256;
    private static final String[] FRESH_WALLET_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] FIND_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] DELIVERY_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] BUCKET_VIEW_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] FUSED_BUCKET_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] BUCKET_POSITIONS_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] QUOTA_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] CONFIRM_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] CONFIRM_CREDITED_EVENT_SQL = new String[SQL_CACHE_LIMIT + 1];
    private static final String[] INSERT_SQL = new String[SQL_CACHE_LIMIT + 1];

    private static String placeholders(int size) {
        return "(?" + ",?".repeat(size - 1) + ")";
    }

    private static String cachedSql(String[] cache, int size, java.util.function.IntFunction<String> builder) {
        if (size <= SQL_CACHE_LIMIT) {
            String existing = cache[size];
            if (existing != null) {
                return existing;
            }
            String built = builder.apply(size);
            cache[size] = built;
            return built;
        }
        return builder.apply(size);
    }
    private final DataSource source;
    private final JdbcTemplate jdbc;
    private final Counter lookups;
    private final Counter inserts;
    private final Counter summaries;
    private final Counter confirmations;
    private final Counter deliveryReads;
    private final Counter bucketReads;
    private final Counter freshBucketViews;
    private final Counter fusedBucketReads;

    CouponIssueBatchStore(DataSource source, MeterRegistry registry) {
        this.source = source;
        jdbc = new JdbcTemplate(source);
        lookups = registry.counter("mall.coupon.issue.ledger.lookups");
        inserts = registry.counter("mall.coupon.issue.ledger.inserts");
        summaries = registry.counter("mall.coupon.issue.ledger.summaries");
        confirmations = registry.counter("mall.coupon.issue.ledger.confirmations");
        deliveryReads = registry.counter("mall.coupon.issue.ledger.delivery.reads");
        bucketReads = registry.counter("mall.coupon.issue.ledger.bucket.reads");
        freshBucketViews = registry.counter("mall.coupon.issue.ledger.bucket.fresh");
        fusedBucketReads = registry.counter("mall.coupon.issue.fused.bucket.reads");
        registry.gauge("mall.coupon.issue.ledger.prepared", this, store -> store.enabled() ? 1 : 0);
    }

    boolean enabled() {
        return CouponBatchJdbc.supported(source);
    }

    boolean sharesWallet(CouponIssueWallet wallet) {
        return enabled() && wallet.backedBy(source);
    }

    boolean singleMysql() {
        return enabled() && source instanceof HikariDataSource pool && pool.getDataSourceJNDI() == null
                && (pool.getDriverClassName() == null || "com.mysql.cj.jdbc.Driver".equals(pool.getDriverClassName()))
                && SINGLE_MYSQL.matcher(pool.getJdbcUrl()).matches();
    }

    private static int bindBuyers(PreparedStatement statement, int index, long template, List<Long> buyers) throws SQLException {
        statement.setLong(index++, template);
        for (long buyer : buyers) {
            statement.setLong(index++, buyer);
        }
        return index;
    }

    Optional<Map<Long, Long>> freshWallet(long template, List<Long> buyers) {
        if (!enabled() || buyers.isEmpty() || TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Combined check requires an independent MySQL read");
        }
        String sql = cachedSql(FRESH_WALLET_SQL, buyers.size(), n -> {
            String p = placeholders(n);
            return WALLET + p + HISTORY + p + ")";
        });
        return jdbc.query(sql, statement -> {
            int index = bindBuyers(statement, 1, template, buyers);
            bindBuyers(statement, index, template, buyers);
        }, rows -> {
            var counts = new HashMap<Long, Long>();
            var remaining = new HashSet<>(buyers);
            boolean existing = false;
            while (rows.next()) {
                Long buyer = rows.getObject("user_id", Long.class);
                Long count = rows.getObject("owned", Long.class);
                if (buyer == null && Long.valueOf(0L).equals(count) && !existing) {
                    existing = true;
                } else if (buyer == null || count == null || count < 1 || !remaining.remove(buyer)) {
                    throw new DataIntegrityViolationException("Unexpected coupon wallet summary");
                } else {
                    counts.put(buyer, count);
                }
            }
            return existing ? Optional.empty() : Optional.of(Map.copyOf(counts));
        });
    }

    List<CouponIssue> find(long template, List<RequestKey> requests) {
        if (!enabled() || requests.isEmpty()) {
            throw new IllegalArgumentException("Expected a nonempty MySQL coupon lookup");
        }
        boolean transactional = TransactionSynchronizationManager.isActualTransactionActive();
        if (transactional) {
            CouponBatchJdbc.requireTransaction(source);
        }
        String sql = cachedSql(FIND_SQL, requests.size(),
                n -> READ + KEY + (" OR " + KEY).repeat(n - 1) + ")");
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
        }, CouponIssueBatchStore::readIssue);
        lookups.increment(requests.size());
        return matches;
    }

    private static CouponIssue readIssue(ResultSet rs, int index) throws SQLException {
        return new CouponIssue(rs.getLong("claim_id"), rs.getLong("template_id"),
                rs.getLong("user_id"), rs.getObject("merchant_id", Long.class), rs.getString("request_key"),
                rs.getLong("user_ordinal"), rs.getString("payload"), rs.getString("trace_id"), rs.getInt("attempts"),
                rs.getBoolean("delivered"));
    }

    List<CouponIssue> deliveryEntries(List<Long> ids) {
        if (!enabled() || ids.isEmpty() || TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Expected a standalone MySQL delivery lookup");
        }
        String sql = cachedSql(DELIVERY_SQL, ids.size(), n -> SELECT + "claim_id IN " + placeholders(n));
        var found = jdbc.query(sql, statement -> {
            int index = 1;
            for (long id : ids) {
                statement.setLong(index++, id);
            }
        }, CouponIssueBatchStore::readIssue);
        deliveryReads.increment(found.size());
        return found;
    }

    private int requireTransactionalIds(List<Long> ids) {
        if (!enabled() || ids.isEmpty()) {
            throw new IllegalArgumentException("Expected nonempty MySQL identifiers");
        }
        CouponBatchJdbc.requireTransaction(source);
        return ids.size();
    }

    BucketView bucketView(long template, List<Long> buyers) {
        return bucketView(template, buyers, false);
    }

    BucketView fusedBucketView(long template, List<Long> buyers) {
        if (!singleMysql()) {
            throw new IllegalStateException("Fused coupon admission requires a single MySQL database");
        }
        var view = bucketView(template, buyers, true);
        fusedBucketReads.increment();
        return view;
    }

    private BucketView bucketView(long template, List<Long> buyers, boolean includeWallet) {
        String sql = cachedSql(includeWallet ? FUSED_BUCKET_SQL : BUCKET_VIEW_SQL, requireTransactionalIds(buyers), n -> {
            String ids = placeholders(n);
            String wallet = includeWallet ? WALLET_EXISTS + ids + ") AS wallet_history" : "";
            return BUCKET_VIEW + ids + ") AS buyer_history" + wallet + " FROM coupon_template t WHERE t.id=?";
        });
        return jdbc.query(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            int index = bindBuyers(statement, 1, template, buyers);
            if (includeWallet) {
                index = bindBuyers(statement, index, template, buyers);
            }
            statement.setLong(index, template);
        }, rows -> {
            if (!rows.next()) {
                return new BucketView(null, false);
            }
            boolean history = historyMarker(rows, "buyer_history");
            boolean walletHistory = includeWallet && historyMarker(rows, "wallet_history");
            var current = readTemplate(rows);
            if (!Long.valueOf(template).equals(current.getId()) || rows.next()) {
                throw new DataIntegrityViolationException("Unexpected bucket template");
            }
            if (!history && !walletHistory) {
                bucketReads.increment();
                freshBucketViews.increment();
            }
            return new BucketView(current, history, walletHistory);
        });
    }

    private static boolean historyMarker(ResultSet rows, String column) throws SQLException {
        int value = rows.getInt(column);
        if (rows.wasNull() || value < 0 || value > 1) {
            throw new DataIntegrityViolationException("Invalid bucket history marker");
        }
        return value == 1;
    }

    private static CouponTemplate readTemplate(ResultSet rows) throws SQLException {
        var current = new CouponTemplate();
        current.setId(rows.getObject(1, Long.class));
        current.setMerchantId(rows.getObject(2, Long.class));
        current.setName(rows.getString(3));
        current.setType(rows.getObject(4, Integer.class));
        current.setDiscountValue(rows.getBigDecimal(5));
        current.setMaxDiscountAmount(rows.getBigDecimal(6));
        current.setThreshold(rows.getBigDecimal(7));
        current.setTarget(rows.getObject(8, Integer.class));
        current.setProductCode(rows.getString(9));
        current.setTotal(rows.getObject(10, Integer.class));
        current.setReceived(rows.getObject(11, Integer.class));
        current.setPerUserLimit(rows.getObject(12, Integer.class));
        current.setValidDays(rows.getObject(13, Integer.class));
        current.setStartTime(rows.getObject(14, LocalDateTime.class));
        current.setEndTime(rows.getObject(15, LocalDateTime.class));
        current.setStatus(rows.getObject(16, Integer.class));
        current.setCreateTime(rows.getObject(17, LocalDateTime.class));
        current.setUpdateTime(rows.getObject(18, LocalDateTime.class));
        return current;
    }

    List<Position> bucketPositions(long template, List<Long> buyers) {
        String sql = cachedSql(BUCKET_POSITIONS_SQL, requireTransactionalIds(buyers),
                n -> BUCKET_POSITIONS + placeholders(n) + " GROUP BY user_id");
        var remaining = new HashSet<>(buyers);
        var result = jdbc.query(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            statement.setLong(1, template);
            int index = 2;
            for (long buyer : buyers) {
                statement.setLong(index++, buyer);
            }
        }, (rs, index) -> {
            Long user = rs.getObject("user_id", Long.class);
            Long ordinal = rs.getObject("ordinal_value", Long.class);
            if (user == null || !remaining.remove(user) || ordinal == null || ordinal < 1) {
                throw new DataIntegrityViolationException("Invalid bucket user position");
            }
            return new Position(user, ordinal);
        });
        bucketReads.increment();
        return result;
    }

    List<BatchQuota> quota(long template, List<Long> buyers) {
        String sql = cachedSql(QUOTA_SQL, requireTransactionalIds(buyers),
                n -> QUOTA + placeholders(n) + " GROUP BY user_id");
        var rows = jdbc.query(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            statement.setLong(1, template);
            statement.setLong(2, template);
            int index = 3;
            for (long buyer : buyers) {
                statement.setLong(index++, buyer);
            }
        }, (rs, index) -> new BatchQuota(rs.getObject("user_id", Long.class),
                rs.getObject("last_ordinal", Long.class), rs.getObject("pending", Long.class)));
        summaries.increment();
        return rows;
    }

    int confirm(long template, List<Long> ids) {
        return confirm(template, ids, false);
    }

    int confirm(long template, List<Long> ids, boolean creditedEvents) {
        String[] cache = creditedEvents ? CONFIRM_CREDITED_EVENT_SQL : CONFIRM_SQL;
        String due = creditedEvents ? ",credited_event_due_at=CURRENT_TIMESTAMP(3)" : "";
        String sql = cachedSql(cache, requireTransactionalIds(ids), n -> CONFIRM + due + CONFIRM_PENDING + placeholders(n));
        int matched = jdbc.update(sql, statement -> {
            CouponBatchJdbc.requireBound(source, statement);
            statement.setLong(1, template);
            int index = 2;
            for (long id : ids) {
                statement.setLong(index++, id);
            }
        });
        confirmations.increment();
        return matched;
    }

    int insert(List<CouponIssue> rows) {
        if (!enabled() || rows.isEmpty()) {
            throw new IllegalArgumentException("Expected a nonempty MySQL coupon batch");
        }
        CouponBatchJdbc.requireTransaction(source);
        String sql = cachedSql(INSERT_SQL, rows.size(), n -> INSERT + ROW + ("," + ROW).repeat(n - 1));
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
