package com.mall.seckill.consumer;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.PurchaseGroups;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.OrderCreationSignals;
import com.mall.seckill.mapper.SoldContribution;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SeckillSoldConsumerTest {

    private final SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
    private final AdmissionMapper admissions = mock(AdmissionMapper.class);
    private final AdmissionInventory inventory = mock();
    private final PlatformTransactionManager manager = mock();
    private final SeckillSoldConsumer consumer = new SeckillSoldConsumer(mapper, admissions, inventory, new TransactionTemplate(manager));

    @Test
    void creationSignalFollowsACommittedBatchAndNeverComesFromCancellationOrRollback() {
        var signals = mock(OrderCreationSignals.class);
        consumer.attachSignals(signals);
        var first = new SimpleTransactionStatus();
        var second = new SimpleTransactionStatus();
        var third = new SimpleTransactionStatus();
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenReturn(first, second, third);
        var message = message("notify");
        message.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        var batch = List.of(message);
        when(mapper.lockActivity(1)).thenReturn(null);
        assertThrows(IllegalStateException.class, () -> consumer.onSoldBatch(batch));
        verifyNoInteractions(signals);
        when(mapper.lockActivity(1)).thenReturn(1L);
        consumer.onCancelBatch(batch);
        verifyNoInteractions(signals);
        consumer.onSoldBatch(batch);
        var order = org.mockito.Mockito.inOrder(manager, signals);
        order.verify(manager).commit(third);
        order.verify(signals).afterCreation(batch);
    }

    @Test
    void failedNotificationCannotReplayCommittedSales() {
        var signals = mock(OrderCreationSignals.class);
        consumer.attachSignals(signals);
        var event = message("event");
        event.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        var batch = List.of(event);
        when(mapper.lockActivity(1)).thenReturn(1L);
        org.mockito.Mockito.doThrow(new IllegalStateException("unavailable")).when(signals).afterCreation(batch);
        consumer.onSoldBatch(batch);
        verify(mapper).addContributions(1, 3);
        verify(signals).afterCreation(batch);
    }

    @Test
    void ordinaryAndActivityReleasesNeverHoldEachOthersLocks() {
        var one = message("one");
        var two = message("two");
        var ordinary = message("ordinary");
        ordinary.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        ordinary.setUserId(9L);
        two.setActivityId(2L);
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.lockActivity(2)).thenReturn(2L);
        var first = new SimpleTransactionStatus();
        var second = new SimpleTransactionStatus();
        var third = new SimpleTransactionStatus();
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenReturn(first, second, third);
        consumer.onCancelBatch(List.of(two, ordinary, one));
        var sequence = org.mockito.Mockito.inOrder(manager, mapper, inventory);
        sequence.verify(inventory).release(0, 9, "ordinary");
        sequence.verify(manager).commit(first);
        sequence.verify(mapper).lockActivity(1);
        sequence.verify(manager).commit(second);
        sequence.verify(mapper).lockActivity(2);
        sequence.verify(manager).commit(third);
    }

    @Test
    void missingActivityRetainsBatchForRetryButDoesNotDelayOtherConfirmations() {
        var later = message("later");
        later.setActivityId(2L);
        var messages = List.of(later, message("missing"));
        when(mapper.lockActivity(1)).thenReturn(null);
        when(mapper.lockActivity(2)).thenReturn(2L);
        var failure = assertThrows(IllegalStateException.class, () -> consumer.onSoldBatch(messages));
        assertEquals("Missing activity 1", failure.getMessage());
        verify(admissions, never()).delivered(1, List.of("missing"));
        verify(admissions).delivered(2, List.of("later"));

        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(2, List.of("later"))).thenReturn(List.of(new SoldContribution("later", 3)));
        consumer.onSoldBatch(messages);
        verify(mapper).addContributions(1, 3);
        verify(mapper).addContributions(2, 3);
        verify(admissions).delivered(1, List.of("missing"));
    }

    @Test
    void cancellationContinuesAfterRowErrorsButStopsOnUnavailableStorage() {
        var later = message("later");
        later.setActivityId(2L);
        var messages = List.of(message("invalid"), later);
        var row = new DataIntegrityViolationException("constraint");
        var outage = new DataAccessResourceFailureException("unavailable");
        when(mapper.lockActivity(1)).thenThrow(row).thenThrow(outage);
        when(mapper.lockActivity(2)).thenReturn(2L);
        assertSame(row, assertThrows(DataIntegrityViolationException.class, () -> consumer.onCancelBatch(messages)));
        verify(admissions).delivered(2, List.of("later"));
        assertSame(outage, assertThrows(DataAccessResourceFailureException.class, () -> consumer.onCancelBatch(messages)));
        verify(mapper).lockActivity(2);
    }

    @Test
    void cancellationAcquiresInventoryBeforeAcknowledgingReceiptsAndDeduplicatesOrders() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        var one = message("one");
        var two = message("two");
        one.setUserId(11L);
        two.setUserId(12L);
        consumer.onCancelBatch(List.of(two, one, two));
        var locks = org.mockito.Mockito.inOrder(mapper, inventory, admissions);
        locks.verify(mapper).lockActivity(1);
        locks.verify(inventory).releaseBatch(1, List.of(new AdmissionOwner("one", 11, 1), new AdmissionOwner("two", 12, 1)));
        locks.verify(admissions).delivered(1, List.of("two", "one"));
    }

    @Test
    void duplicateSalesAndCancelledOrdersDoNotAddContributions() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A", "B"))).thenReturn(List.of(new SoldContribution("B", 0)));
        consumer.onSoldBatch(List.of(message("A"), message("A"), message("B")));
        verify(mapper).saveContributions(1, List.of(new SoldContribution("A", 3)));
        verify(mapper).addContributions(1, 3);
    }

    @Test
    void cancelUsesStoredQuantityAndCreatesTombstoneForUnseenOrders() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A", "B", "C")))
                .thenReturn(List.of(new SoldContribution("A", 5), new SoldContribution("C", 0)));
        consumer.onCancelBatch(List.of(message("A"), message("B"), message("C")));
        verify(mapper).saveContributions(1, List.of(new SoldContribution("A", 0), new SoldContribution("B", 0)));
        verify(mapper).addContributions(1, -5);
        verify(mapper, never()).addContributions(1, -3);
    }

    @Test
    void salesListenOnlyToCommittedOrders() throws NoSuchMethodException {
        var listener = SeckillSoldConsumer.class.getMethod("onSoldBatch", List.class).getAnnotation(KafkaListener.class);
        assertArrayEquals(new String[]{"#{@purchaseGroups.creationTopics()}"}, listener.topics());
        assertEquals("#{@purchaseGroups.sales()}", listener.groupId());
        assertArrayEquals(new String[]{CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED, CommonConstant.MQ_TOPIC_DURABLE_CREATED},
                new PurchaseGroups(false).creationTopics());
        assertArrayEquals(new String[]{CommonConstant.MQ_TOPIC_DURABLE_CREATED}, new PurchaseGroups(true).creationTopics());
    }

    @Test
    void shardedRedisSalesAndCancellationsDoNotTouchDurableReceipts() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        var order = message("A");
        order.setStockBucket(0);
        consumer.onSoldBatch(List.of(order));
        consumer.onCancelBatch(List.of(order));
        verify(mapper).saveContributions(1, List.of(new SoldContribution("A", 3)));
        verify(mapper).saveContributions(1, List.of(new SoldContribution("A", 0)));
        verifyNoInteractions(admissions);
    }

    @Test
    void mixedBatchesAcknowledgeOnlyDurableAndLegacyOrdersWithTheirCorrectScope() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        var redis = message("redis");
        redis.setStockBucket(0);
        var durable = message("sql");
        durable.setStockBucket(SeckillOrderMessage.DURABLE_STOCK_BUCKET);
        var explicit = message("explicit");
        explicit.setStockBucket(2);
        explicit.setDurableAdmission(true);
        var legacy = message("legacy");
        var ordinary = message("ordinary");
        ordinary.setActivityId(null);
        ordinary.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        var messages = List.of(redis, durable, explicit, legacy, ordinary, explicit);

        consumer.onSoldBatch(messages);
        consumer.onCancelBatch(messages);

        verify(admissions, times(2)).delivered(1, List.of("sql", "explicit", "legacy"));
        verify(admissions, times(2)).delivered(0, List.of("ordinary"));
        verify(mapper, never()).lockActivity(0);
    }

    private SeckillOrderMessage message(String id) {
        var message = new SeckillOrderMessage();
        message.setActivityId(1L);
        message.setOrderId(id);
        message.setQuantity(3);
        return message;
    }
}
