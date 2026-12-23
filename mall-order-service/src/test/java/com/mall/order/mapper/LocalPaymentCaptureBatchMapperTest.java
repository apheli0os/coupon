package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper.BatchCharge;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.MappedStatement;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalPaymentCaptureBatchMapperTest {

    private static final Delivery FIRST = new Delivery(81L, "Order-a");
    private static final Delivery SECOND = new Delivery(97L, "Order-b");

    private final MybatisConfiguration configuration = new MybatisConfiguration();

    @Test
    void mapsExactPairsToPrimaryKeyOrderedLocksAndAFreshDeadlineAndChannelCheck() {
        configuration.addMapper(SeckillOrderMapper.class);
        configuration.addMapper(LocalPaymentMapper.class);
        var parameters = Map.of("orders", List.of(FIRST, SECOND), "expectedCount", 2);
        var locks = statement(SeckillOrderMapper.class, "lockPaymentBatch");
        var eligibility = statement(LocalPaymentMapper.class, "canCaptureBatch");
        BoundSql lockSql = locks.getBoundSql(parameters);
        BoundSql eligibilitySql = eligibility.getBoundSql(parameters);
        String key = "(order_id = ? AND user_id = ? AND CAST(order_id AS BINARY) = CAST(? AS BINARY))";
        String userIn = "user_id IN ( ? , ? )";
        String pairedOrders = userIn + " AND ( " + key + " OR " + key + " )";

        assertTrue(sql(lockSql).contains("FROM seckill_order FORCE INDEX (PRIMARY) WHERE " + pairedOrders + " ORDER BY order_id FOR UPDATE"));
        assertTrue(sql(eligibilitySql).contains("FROM local_channel_charge FORCE INDEX (PRIMARY) WHERE " + userIn + " AND (user_id, order_id) IN"));
        assertTrue(sql(eligibilitySql).contains("WHERE status = 0 AND create_time > DATE_SUB(NOW(), INTERVAL 15 MINUTE) AND " + pairedOrders));
        assertFalse(sql(eligibilitySql).contains("FOR UPDATE"));
        assertFalse(locks.isUseCache());
        assertFalse(eligibility.isUseCache());
        assertTrue(locks.isFlushCacheRequired());
        assertTrue(eligibility.isFlushCacheRequired());
        var orderKeys = List.of(FIRST.userId(), SECOND.userId(),
                FIRST.orderId(), FIRST.userId(), FIRST.orderId(), SECOND.orderId(), SECOND.userId(), SECOND.orderId());
        assertEquals(orderKeys, bindings(lockSql));
        assertEquals(List.of(FIRST.userId(), SECOND.userId(),
                FIRST.userId(), FIRST.orderId(), SECOND.userId(), SECOND.orderId(),
                FIRST.userId(), SECOND.userId(),
                FIRST.orderId(), FIRST.userId(), FIRST.orderId(), SECOND.orderId(), SECOND.userId(), SECOND.orderId(), 2),
                bindings(eligibilitySql));
    }

    @Test
    void chargeWritesAreOneStrictInsertWithTheOriginalDeliverySchedule() {
        configuration.addMapper(LocalPaymentMapper.class);
        var first = new BatchCharge(FIRST.userId(), FIRST.orderId(), new BigDecimal("10.00"));
        var second = new BatchCharge(SECOND.userId(), SECOND.orderId(), new BigDecimal("8.20"));
        var statement = statement(LocalPaymentMapper.class, "insertBatchCharges").getBoundSql(Map.of("charges", List.of(first, second)));
        String sql = sql(statement);
        assertTrue(sql.startsWith("INSERT INTO local_channel_charge(user_id, order_id, captured_amount, next_attempt) VALUES"));
        assertEquals(2, sql.split("NOW\\(6\\) \\+ INTERVAL 5 SECOND", -1).length - 1);
        assertFalse(sql.contains("ON DUPLICATE"));
        assertEquals(List.of(first.userId(), first.orderId(), first.amount(),
                second.userId(), second.orderId(), second.amount()), bindings(statement));
    }

    private MappedStatement statement(Class<?> mapper, String method) {
        return configuration.getMappedStatement(mapper.getName() + "." + method);
    }

    private List<Object> bindings(BoundSql bound) {
        var parameters = configuration.newMetaObject(bound.getParameterObject());
        return bound.getParameterMappings().stream().map(mapping -> {
            String property = mapping.getProperty();
            return bound.hasAdditionalParameter(property) ? bound.getAdditionalParameter(property) : parameters.getValue(property);
        }).toList();
    }

    private static String sql(BoundSql bound) {
        return bound.getSql().replaceAll("\\s+", " ").strip();
    }
}
