package com.mall.coupon.service.impl;

import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.UserCouponMapper;
import lombok.RequiredArgsConstructor;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.apache.shardingsphere.infra.datanode.DataNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongFunction;

@Component
@RequiredArgsConstructor
public class CouponIssueWallet {
    private final UserCouponMapper coupons;
    private final CouponIssueTransactions transactions;
    private final DataSource dataSource;
    private CouponWalletBatchWriter writer;

    @Autowired(required = false)
    void configureWriter(CouponWalletBatchWriter writer) {
        this.writer = writer;
    }

    Map<Long, Long> counts(long templateId, List<Long> users) {
        var counts = new HashMap<Long, Long>();
        for (var position : coupons.issuanceCounts(templateId, users)) {
            counts.merge(position.userId(), position.total(), Math::addExact);
        }
        return counts;
    }

    Map<Long, UserCoupon> existing(List<CouponClaimMessage> batch) {
        return index(coupons.issuedCoupons(batch.stream().map(CouponClaimMessage::getUserId).distinct().toList(),
                batch.stream().map(CouponClaimMessage::getId).toList()));
    }

    private static Map<Long, UserCoupon> index(List<UserCoupon> rows) {
        var byId = new HashMap<Long, UserCoupon>();
        for (var row : rows) {
            if (byId.putIfAbsent(row.getId(), row) != null) {
                throw new DataIntegrityViolationException("Claim ID appears in multiple wallets");
            }
        }
        return byId;
    }

    LongFunction<?> routes() {
        return CouponExpirationRoutes.forDataSource(dataSource);
    }

    boolean backedBy(DataSource source) {
        return source != null && source == dataSource;
    }

    LongFunction<?> databases() {
        var route = routes();
        return user -> {
            var target = route.apply(user);
            return target instanceof DataNode node ? node.getDataSourceName() : target;
        };
    }

    void materialize(List<CouponClaimMessage> batch) {
        transactions.commit(() -> insertVerified(batch));
    }

    boolean supportsGrouping() {
        return CouponBatchJdbc.supported(dataSource) || dataSource instanceof ShardingSphereDataSource;
    }

    void materializeTogether(String database, List<CouponClaimMessage> batch) {
        if (!supportsGrouping()) {
            throw new IllegalStateException("Unknown wallet data source");
        }
        var route = routes();
        var tables = new TreeMap<String, List<CouponClaimMessage>>();
        var ids = new HashSet<Long>();
        for (var message : batch) {
            if (message.getId() == null || message.getUserId() == null || !ids.add(message.getId())
                    || !(route.apply(message.getUserId()) instanceof DataNode node)
                    || !node.getDataSourceName().equals(database)) {
                throw new DataIntegrityViolationException("Wallet batch has an ambiguous identity or database");
            }
            tables.computeIfAbsent(node.getTableName(), key -> new ArrayList<>()).add(message);
        }
        if (!tables.isEmpty()) {
            transactions.commit(() -> {
                tables.values().forEach(this::insertVerified);
                return batch.size();
            });
        }
    }

    private int insertVerified(List<CouponClaimMessage> batch) {
        var rows = batch.stream().map(CouponIssueSnapshot::wallet).toList();
        Map<Long, UserCoupon> persisted;
        if (writer != null && writer.enabled()) {
            persisted = index(writer.insertAndRead(rows));
        } else {
            coupons.batchInsertIgnore(rows);
            persisted = existing(batch);
        }
        batch.forEach(message -> CouponIssueSnapshot.verify(message, persisted.get(message.getId())));
        return batch.size();
    }
}
