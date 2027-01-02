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
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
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

    @BeforeEach
    void expectFullWrites() {
        when(mapper.insertContributions(anyLong(), anyList())).thenAnswer(call -> call.<List<?>>getArgument(1).size());
        when(mapper.cancelContributions(anyLong(), anyList())).thenAnswer(call -> call.<List<?>>getArgument(1).size());
        when(mapper.addContributions(anyLong(), anyInt())).thenReturn(1);
    }

    private SeckillOrderMessage durableSale(String order) {
        var event = message(order);
        event.setStockBucket(SeckillOrderMessage.KAFKA_DURABLE_STOCK_BUCKET);
        return event;
    }

    @Test
    void freshSalesTakeTheActivityLockBeforeInsertingAndNotifyOnlyAfterCommit() {
        var metrics = new SimpleMeterRegistry();
        var signals = mock(OrderCreationSignals.class);
        consumer.configureSales(true, metrics);
        consumer.attachSignals(signals);
        var tx = new SimpleTransactionStatus();
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenReturn(tx);
        when(mapper.tryAddSales(1, 6)).thenReturn(1);
        var batch = List.of(durableSale("A"), durableSale("B"), durableSale("A"));
        consumer.onSoldBatch(batch);
        var sequence = org.mockito.Mockito.inOrder(mapper, manager, signals);
        sequence.verify(mapper).tryAddSales(1, 6);
        sequence.verify(mapper).insertContributions(1, List.of(new SoldContribution("A", 3), new SoldContribution("B", 3)));
        sequence.verify(manager).commit(tx);
        sequence.verify(signals).afterCreation(batch);
        verify(mapper, never()).lockActivity(anyLong());
        verify(mapper, never()).contributions(anyLong(), anyList());
        verifyNoInteractions(admissions);
        assertEquals(2.0, metrics.get("mall.seckill.sales.fast.rows").counter().count());
        assertEquals(1.0, metrics.get("mall.seckill.sales.entry.batches").counter().count());
        assertEquals(3.0, metrics.get("mall.seckill.sales.entry.messages").counter().count());
    }

    @Test
    void entryCountersCoverDefaultPathIgnoreInvalidAndCancelAndSkipFailures() {
        var metrics = new SimpleMeterRegistry();
        consumer.configureSales(false, metrics);
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> new SimpleTransactionStatus());
        when(mapper.lockActivity(1)).thenReturn(1L);
        var validA = durableSale("A");
        var validB = durableSale("B");
        var missingOrderId = durableSale(null);
        var missingActivity = durableSale("C");
        missingActivity.setActivityId(null);

        consumer.onSoldBatch(Arrays.asList(validA, null, missingOrderId, missingActivity, validB));
        assertEquals(1.0, metrics.get("mall.seckill.sales.entry.batches").counter().count());
        assertEquals(2.0, metrics.get("mall.seckill.sales.entry.messages").counter().count());

        consumer.onSoldBatch(null);
        consumer.onSoldBatch(List.of());
        consumer.onSoldBatch(Arrays.asList(null, missingOrderId, missingActivity));
        consumer.onCancelBatch(List.of(validA));
        assertEquals(1.0, metrics.get("mall.seckill.sales.entry.batches").counter().count());
        assertEquals(2.0, metrics.get("mall.seckill.sales.entry.messages").counter().count());

        when(mapper.lockActivity(1)).thenReturn(null);
        assertThrows(IllegalStateException.class, () -> consumer.onSoldBatch(List.of(durableSale("D"))));
        assertEquals(1.0, metrics.get("mall.seckill.sales.entry.batches").counter().count());
        assertEquals(2.0, metrics.get("mall.seckill.sales.entry.messages").counter().count());

        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A"))).thenReturn(List.of(new SoldContribution("A", 3)));
        consumer.onSoldBatch(List.of(validA));
        verify(mapper, times(1)).addContributions(1, 6);
        verify(mapper, times(1)).addContributions(anyLong(), anyInt());
        assertEquals(2.0, metrics.get("mall.seckill.sales.entry.batches").counter().count());
        assertEquals(3.0, metrics.get("mall.seckill.sales.entry.messages").counter().count());
    }

    @Test
    void failingEntryMetricsNeverBreakNotificationOrCauseReplay() {
        var registry = mock(MeterRegistry.class);
        var failingCounter = mock(Counter.class);
        org.mockito.Mockito.doThrow(new IllegalStateException("meter down")).when(failingCounter).increment();
        when(registry.counter(org.mockito.ArgumentMatchers.anyString())).thenReturn(failingCounter);
        var signals = mock(OrderCreationSignals.class);
        consumer.configureSales(false, registry);
        consumer.attachSignals(signals);
        when(mapper.lockActivity(1)).thenReturn(1L);
        var batch = List.of(durableSale("E"));
        consumer.onSoldBatch(batch);
        verify(mapper).addContributions(1, 3);
        verify(signals).afterCreation(batch);
    }

    @Test
    void replayRollsBackTheWholeIncrementBeforeRecheckingTheRemainingOrders() {
        var metrics = new SimpleMeterRegistry();
        consumer.configureSales(true, metrics);
        var first = new SimpleTransactionStatus();
        var second = new SimpleTransactionStatus();
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenReturn(first, second);
        when(mapper.tryAddSales(1, 9)).thenReturn(1);
        when(mapper.lockActivity(1)).thenReturn(1L);
        var rows = List.of(new SoldContribution("A", 3), new SoldContribution("B", 3), new SoldContribution("C", 3));
        when(mapper.insertContributions(1, rows)).thenThrow(new DuplicateKeyException("replayed"));
        when(mapper.contributions(1, List.of("A", "B", "C"))).thenReturn(
                List.of(new SoldContribution("A", 0), new SoldContribution("B", 3)));
        consumer.onSoldBatch(List.of(durableSale("A"), durableSale("B"), durableSale("C")));
        var sequence = org.mockito.Mockito.inOrder(mapper, manager);
        sequence.verify(mapper).tryAddSales(1, 9);
        sequence.verify(mapper).insertContributions(1, rows);
        sequence.verify(manager).commit(first);
        org.junit.jupiter.api.Assertions.assertTrue(first.isRollbackOnly());
        sequence.verify(mapper).lockActivity(1);
        sequence.verify(mapper).contributions(1, List.of("A", "B", "C"));
        sequence.verify(mapper).insertContributions(1, List.of(new SoldContribution("C", 3)));
        sequence.verify(mapper).addContributions(1, 3);
        sequence.verify(manager).commit(second);
        assertEquals(1.0, metrics.get("mall.seckill.sales.fast.rereads").counter().count());
        assertEquals(0.0, metrics.get("mall.seckill.sales.fast.rows").counter().count());
    }

    @Test
    void unavailableOrPartialInsertDoesNotTriggerFallbackOrSignal() {
        var signals = mock(OrderCreationSignals.class);
        consumer.attachSignals(signals);
        consumer.configureSales(true, new SimpleMeterRegistry());
        var tx = new SimpleTransactionStatus();
        var retry = new SimpleTransactionStatus();
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenReturn(tx, retry);
        when(mapper.tryAddSales(1, 3)).thenReturn(1);
        when(mapper.insertContributions(1, List.of(new SoldContribution("A", 3))))
                .thenReturn(0).thenThrow(new DataAccessResourceFailureException("storage"));
        var batch = List.of(durableSale("A"));
        assertThrows(DataIntegrityViolationException.class, () -> consumer.onSoldBatch(batch));
        assertThrows(DataAccessResourceFailureException.class, () -> consumer.onSoldBatch(batch));
        verify(manager).rollback(tx);
        verify(manager).rollback(retry);
        verify(mapper, never()).lockActivity(anyLong());
        verifyNoInteractions(signals);
    }

    @Test
    void ambiguousCommitMustReachKafkaWithoutInlineReplay() {
        var signals = mock(OrderCreationSignals.class);
        consumer.attachSignals(signals);
        consumer.configureSales(true, new SimpleMeterRegistry());
        var tx = new SimpleTransactionStatus();
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenReturn(tx);
        when(mapper.tryAddSales(1, 3)).thenReturn(1);
        org.mockito.Mockito.doThrow(new DuplicateKeyException("commit outcome unknown")).when(manager).commit(tx);
        assertThrows(DuplicateKeyException.class, () -> consumer.onSoldBatch(List.of(durableSale("A"))));
        verify(mapper, never()).lockActivity(anyLong());
        verifyNoInteractions(signals);
    }

    @Test
    void fullActivityReplaysAgainstExistingRecordsAndCancellationUsesStoredQuantity() {
        consumer.configureSales(true, new SimpleMeterRegistry());
        when(manager.getTransaction(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> new SimpleTransactionStatus());
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A"))).thenReturn(List.of(new SoldContribution("A", 2)));
        consumer.onSoldBatch(List.of(durableSale("A")));
        consumer.onCancelBatch(List.of(durableSale("A")));
        verify(mapper).tryAddSales(1, 3);
        verify(mapper).cancelContributions(1, List.of("A"));
        verify(mapper).addContributions(1, -2);
        verify(mapper, never()).insertContributions(anyLong(), anyList());
    }

    @Test
    void ambiguousOrderIdentityAndOverflowNeverUpdateSales() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("a"))).thenReturn(List.of(new SoldContribution("A", 0)));
        assertThrows(DataIntegrityViolationException.class, () -> consumer.onSoldBatch(List.of(message("a"))));
        var high = message("A");
        high.setQuantity(Integer.MAX_VALUE);
        assertThrows(DataIntegrityViolationException.class, () -> consumer.onSoldBatch(List.of(high, message("B"))));
        var invalid = message("bad");
        invalid.setQuantity(0);
        assertThrows(DataIntegrityViolationException.class, () -> consumer.onSoldBatch(List.of(invalid)));
        verify(mapper, never()).insertContributions(anyLong(), anyList());
        verify(mapper, never()).addContributions(anyLong(), anyInt());
    }

    @Test
    void mixedProtocolsAndCallerTransactionsNeverUseSpeculativeSalesWrites() {
        consumer.configureSales(true, new SimpleMeterRegistry());
        when(mapper.lockActivity(1)).thenReturn(1L);
        consumer.onSoldBatch(List.of(message("legacy"), durableSale("durable")));
        verify(admissions).delivered(1, List.of("legacy"));
        org.springframework.transaction.support.TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            consumer.onSoldBatch(List.of(durableSale("joined")));
        } finally {
            org.springframework.transaction.support.TransactionSynchronizationManager.setActualTransactionActive(false);
        }
        verify(mapper, times(2)).lockActivity(1);
        verify(mapper, never()).tryAddSales(anyLong(), anyInt());
    }

    @Test
    void partialCancellationCannotReleaseInventoryOrAcknowledgeReceipts() {
        var event = message("cancel");
        event.setUserId(56L);
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("cancel"))).thenReturn(List.of(new SoldContribution("cancel", 3)));
        when(mapper.cancelContributions(1, List.of("cancel"))).thenReturn(0);
        assertThrows(DataIntegrityViolationException.class, () -> consumer.onCancelBatch(List.of(event)));
        verifyNoInteractions(inventory, admissions);
        verify(mapper, never()).addContributions(anyLong(), anyInt());
    }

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
        verify(mapper).insertContributions(1, List.of(new SoldContribution("A", 3)));
        verify(mapper).addContributions(1, 3);
    }

    @Test
    void cancelUsesStoredQuantityAndCreatesTombstoneForUnseenOrders() {
        when(mapper.lockActivity(1)).thenReturn(1L);
        when(mapper.contributions(1, List.of("A", "B", "C")))
                .thenReturn(List.of(new SoldContribution("A", 5), new SoldContribution("C", 0)));
        consumer.onCancelBatch(List.of(message("A"), message("B"), message("C")));
        verify(mapper).insertContributions(1, List.of(new SoldContribution("B", 0)));
        verify(mapper).cancelContributions(1, List.of("A"));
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
        verify(mapper).insertContributions(1, List.of(new SoldContribution("A", 3)));
        verify(mapper).insertContributions(1, List.of(new SoldContribution("A", 0)));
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

    @Test
    @SuppressWarnings("unchecked")
    void configuresOptionalSalesFetchBatchPropertiesWithValidation() {
        assertArrayEquals(new String[0], consumer.salesFetchProperties());

        var meters = new SimpleMeterRegistry();
        ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(meters);
        try {
            consumer.configureSalesFetch(100, 0, provider);
            assertArrayEquals(new String[]{"fetch.max.wait.ms=100", "fetch.min.bytes=8192"},
                    consumer.salesFetchProperties());
            assertEquals(100.0, meters.get("mall.seckill.sales.fetch_wait_ms").gauge().value());

            consumer.configureSalesFetch(80, 4096, null);
            assertArrayEquals(new String[]{"fetch.max.wait.ms=80", "fetch.min.bytes=4096"},
                    consumer.salesFetchProperties());

            consumer.configureSalesFetch(0, 2048, null);
            assertArrayEquals(new String[]{"fetch.min.bytes=2048"}, consumer.salesFetchProperties());

            assertThrows(IllegalArgumentException.class, () -> consumer.configureSalesFetch(-1, 0, null));
            assertThrows(IllegalArgumentException.class, () -> consumer.configureSalesFetch(501, 0, null));
            assertThrows(IllegalArgumentException.class, () -> consumer.configureSalesFetch(0, -1, null));
        } finally {
            meters.close();
        }
    }

    private SeckillOrderMessage message(String id) {
        var message = new SeckillOrderMessage();
        message.setActivityId(1L);
        message.setOrderId(id);
        message.setQuantity(3);
        return message;
    }
}
