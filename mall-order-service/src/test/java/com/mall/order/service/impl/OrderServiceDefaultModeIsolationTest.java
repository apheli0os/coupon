package com.mall.order.service.impl;

import com.mall.common.R;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.feign.AdmissionFeignClient;
import com.mall.order.feign.CouponFeignClient;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import com.mall.order.service.LocalPayments;
import com.mall.order.service.OrderCommitMetrics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderServiceDefaultModeIsolationTest {

    private SeckillOrderMapper orderMapper;
    private AdmissionFeignClient admissions;
    private KafkaDurableRecordMapper kafkaDurableRecords;
    private OrderServiceImpl service;
    private KafkaTemplate<String, Object> publisher;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        orderMapper = mock(SeckillOrderMapper.class);
        admissions = mock(AdmissionFeignClient.class);
        kafkaDurableRecords = mock(KafkaDurableRecordMapper.class);
        BadSqlGrammarException missingTable = new BadSqlGrammarException(
                "select", "seckill_kafka_durable_record", new SQLException("Table doesn't exist"));
        when(kafkaDurableRecords.findByOrderId(anyString())).thenThrow(missingTable);
        when(kafkaDurableRecords.markReleased(anyString(), anyLong())).thenThrow(missingTable);

        TransactionTemplate tx = mock(TransactionTemplate.class);
        when(tx.execute(any())).thenAnswer(inv -> {
            org.springframework.transaction.support.TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(null);
        });

        publisher = mock(KafkaTemplate.class);
        service = new OrderServiceImpl(
                orderMapper,
                mock(StringRedisTemplate.class),
                mock(LuaScriptExecutor.class),
                tx,
                mock(OrderCommitMetrics.class),
                mock(CouponFeignClient.class),
                mock(SeckillReservationStore.class),
                mock(ReleasedReservationMapper.class),
                admissions,
                mock(LocalPayments.class),
                kafkaDurableRecords,
                publisher);
    }

    @Test
    void brokerAcknowledgementDoesNotConfirmStockReturn() {
        var original = order("cancel", 42, 11, SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        original.setStatus(2);
        var record = new KafkaDurableRecordMapper.DurableRecord("cancel", 11, 42, "key", 1, 1, 1, 1, 0,
                "signature", "RELEASED", 0, 1L, null);
        org.mockito.Mockito.doReturn(record).when(kafkaDurableRecords).findByOrderId("cancel");
        org.mockito.Mockito.doReturn(0).when(kafkaDurableRecords).markReleased("cancel", 42);
        when(publisher.send(anyString(), anyString(), any(SeckillOrderMessage.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        service.restoreStockForCancelledOrder(original);
        verify(publisher).send(anyString(), anyString(), any(SeckillOrderMessage.class));
        verifyNoInteractions(orderMapper);
    }

    private static SeckillOrder order(String id, long userId, long activityId, int bucket) {
        SeckillOrder o = new SeckillOrder();
        o.setOrderId(id);
        o.setUserId(userId);
        o.setActivityId(activityId);
        o.setStockBucket(bucket);
        o.setStatus(0);
        return o;
    }

    @Test
    void legacyAndSqlDurableCancelAndExpireNeverTouchV11Table() {
        SeckillOrder legacy = order("ORD-LEG-1", 11L, 100L, 3);
        when(orderMapper.findOwned("ORD-LEG-1", 11L)).thenReturn(legacy);
        when(orderMapper.cancel("ORD-LEG-1", 11L)).thenReturn(1);
        when(admissions.releaseLegacy(100L, 11L, "ORD-LEG-1", 3)).thenReturn(R.ok(true));

        service.cancel("ORD-LEG-1", 11L, false);
        verify(orderMapper).markStockRestored("ORD-LEG-1", 11L);

        SeckillOrder sqlDurable = order("ORD-SQL-1", 12L, 100L, SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        when(orderMapper.cancelExpired("ORD-SQL-1", 12L)).thenReturn(1);
        when(admissions.release(100L, 12L, "ORD-SQL-1")).thenReturn(R.ok(true));
        assertTrue(service.cancelExpired(sqlDurable));
        verify(orderMapper).markStockRestored("ORD-SQL-1", 12L);

        SeckillOrder batchRow = order("ORD-BATCH-1", 13L, 100L, 2);
        when(orderMapper.cancelExpiredBatch(anyLong(), anyList())).thenReturn(1);
        when(admissions.releaseLegacyBatch(anyLong(), anyList())).thenReturn(R.ok(List.of("ORD-BATCH-1")));
        service.cancelExpiredBatch(100L, List.of(batchRow));
        verify(orderMapper).markRestoredBatch(100L, List.of(batchRow));

        verifyNoInteractions(kafkaDurableRecords);
    }
}
