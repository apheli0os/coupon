package com.mall.coupon.service.impl;

import com.mall.coupon.mapper.UserCouponMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public final class CouponClaimCountPages {
    private static final String BY_TEMPLATE = "SELECT user_id, COUNT(*) FROM user_coupon WHERE template_id=?";
    private static final String GROUP = " GROUP BY user_id ORDER BY user_id LIMIT ?";
    private final UserCouponMapper coupons;
    private final JdbcTemplate jdbc;
    private final int pageSize;
    private final Counter users;
    private final Timer latency;

    public CouponClaimCountPages(UserCouponMapper coupons) {
        this(coupons, null, null, false);
    }

    @Autowired
    public CouponClaimCountPages(UserCouponMapper coupons, DataSource source, MeterRegistry registry,
                                 @Value("${mall.coupon.reconcile-bound-pages:false}") boolean enabled) {
        this.coupons = coupons;
        jdbc = enabled && CouponBatchJdbc.supported(source) ? new JdbcTemplate(source) : null;
        pageSize = jdbc == null ? 256 : 1024;
        users = registry == null ? null : registry.counter("mall.coupon.reconcile.scanned.users");
        latency = registry == null ? null : registry.timer("mall.coupon.reconcile.page");
        if (registry != null) {
            registry.gauge("mall.coupon.reconcile.page.size", this, reader -> reader.pageSize);
        }
    }

    public Page read(long template, Long after) {
        long started = System.nanoTime();
        Page page = new Page(pageSize, after);
        if (jdbc == null) {
            for (var row : coupons.pageClaimCounts(template, after, pageSize)) {
                page.append(Long.parseLong(row.get("userId").toString()), ((Number) row.get("cnt")).longValue());
            }
        } else {
            String sql = BY_TEMPLATE + (after == null ? "" : " AND user_id>?") + GROUP;
            jdbc.query(sql, statement -> {
                statement.setLong(1, template);
                int index = 2;
                if (after != null) {
                    statement.setLong(index++, after);
                }
                statement.setInt(index, pageSize);
            }, row -> {
                long user = row.getLong(1);
                if (row.wasNull()) {
                    throw new DataIntegrityViolationException("Missing wallet owner");
                }
                page.append(user, row.getLong(2));
            });
        }
        observe(page.size(), started);
        return page;
    }

    private void observe(int size, long started) {
        if (latency != null && users != null) {
            try {
                latency.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
                users.increment(size);
            } catch (RuntimeException unavailable) {
                return;
            }
        }
    }

    public static final class Page {
        private final List<String> keys;
        private final long[] counts;
        private Long cursor;

        private Page(int limit, Long after) {
            keys = new ArrayList<>(limit);
            counts = new long[limit];
            cursor = after;
        }

        private void append(long id, long count) {
            boolean repeated = cursor != null && id <= cursor;
            if (repeated || count < 1 || keys.size() == counts.length) {
                throw new DataIntegrityViolationException("Invalid wallet reconciliation page");
            }
            counts[keys.size()] = count;
            keys.add(Long.toString(id));
            cursor = id;
        }

        public int size() {
            return keys.size();
        }

        public List<String> users(int start, int end) {
            return List.copyOf(keys.subList(start, end));
        }

        public long count(int index) {
            return counts[java.util.Objects.checkIndex(index, size())];
        }

        public Long next() {
            return size() == counts.length ? cursor : null;
        }
    }
}
