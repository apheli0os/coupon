package com.mall.coupon.service.impl;

import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.mapper.UserCouponMapper;
import lombok.RequiredArgsConstructor;
import org.apache.shardingsphere.infra.datanode.DataNode;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongFunction;

@Component
@RequiredArgsConstructor
public class CouponIssueWallet {
    private final UserCouponMapper coupons;
    private final CouponIssueTransactions transactions;
    private final DataSource dataSource;

    Map<Long, Long> counts(long templateId, List<Long> users) {
        var counts = new HashMap<Long, Long>();
        for (var position : coupons.issuanceCounts(templateId, users)) {
            counts.merge(position.userId(), position.total(), Math::addExact);
        }
        return counts;
    }

    Map<Long, UserCoupon> existing(List<CouponClaimMessage> batch) {
        var byId = new HashMap<Long, UserCoupon>();
        for (var row : coupons.issuedCoupons(batch.stream().map(CouponClaimMessage::getUserId).distinct().toList(),
                batch.stream().map(CouponClaimMessage::getId).toList())) {
            if (byId.putIfAbsent(row.getId(), row) != null) {
                throw new DataIntegrityViolationException("Claim ID appears in multiple wallets");
            }
        }
        return byId;
    }

    LongFunction<?> routes() {
        return CouponExpirationRoutes.forDataSource(dataSource);
    }

    LongFunction<?> databases() {
        var route = routes();
        return user -> {
            var target = route.apply(user);
            return target instanceof DataNode node ? node.getDataSourceName() : target;
        };
    }

    void materialize(List<CouponClaimMessage> batch) {
        transactions.commit(() -> {
            coupons.batchInsertIgnore(batch.stream().map(CouponIssueSnapshot::wallet).toList());
            var persisted = existing(batch);
            batch.forEach(message -> CouponIssueSnapshot.verify(message, persisted.get(message.getId())));
            return batch.size();
        });
    }
}
