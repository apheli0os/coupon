package com.mall.order.service;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ActivityMeta;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationBatch;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationSnapshot;
import com.mall.common.seckill.KafkaDurableReservationStore.ReservationState;
import com.mall.order.consumer.KafkaDurableOrderConsumer;
import com.mall.order.mapper.DurableOrderDatabase;
import com.mall.order.mapper.KafkaDurableRecordMapper;
import com.mall.order.mapper.ReleasedReservationMapper;
import com.mall.order.mapper.SeckillOrderMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDurableOrderTransactionTest {
    private final String key = UUID.randomUUID().toString();
    private final DurableOrderDatabase database = new DurableOrderDatabase();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final KafkaDurableReservationStore reservations = mock(KafkaDurableReservationStore.class);
    private final CommitCounter transactions = new CommitCounter();
    private KafkaDurableOrderConsumer.OrderedBatch listener;
    private KafkaDurableOrderService service;

    private final class CommitCounter extends DataSourceTransactionManager {
        private int commits;
        private int loseReplyAt;

        private CommitCounter() {
            super(database.source());
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            super.doCommit(status);
            if (++commits == loseReplyAt) {
                throw new TransactionSystemException("Lost commit reply");
            }
        }
    }

    @BeforeEach
    void connect() {
        rebuildConsumer();
        when(reservations.readMeta(anyLong())).thenReturn(new ActivityMeta("redis-kafka-durable", 1, 16, "run-a"));
    }

    private void rebuildConsumer() {
        var config = new MybatisConfiguration(new Environment("orders", new SpringManagedTransactionFactory(), database.source()));
        config.addMapper(SeckillOrderMapper.class);
        config.addMapper(KafkaDurableRecordMapper.class);
        config.addMapper(ReleasedReservationMapper.class);
        var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(config));
        var env = new MockEnvironment();
        service = new KafkaDurableOrderService(session.getMapper(SeckillOrderMapper.class),
                session.getMapper(KafkaDurableRecordMapper.class), session.getMapper(ReleasedReservationMapper.class),
                reservations, new TransactionTemplate(transactions), new InternalServiceKey(key, env), registry);
        service.configureCombinedCheck(env);
        listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), registry);
    }

    @AfterEach
    void close() {
        registry.close();
        database.close();
    }

    @Test
    void closingNeedsEveryAllocationAndTheActualOutstandingCount() {
        assertTrue(service.readyToClose(42, 0, 0));
        listener.accept(records(2, 2));
        assertTrue(service.readyToClose(42, 2, 2));
        assertFalse(service.readyToClose(42, 1, 1));
        assertFalse(service.readyToClose(42, 3, 2));
        assertFalse(service.readyToClose(42, 2, 1));
        var jdbc = database.jdbc();
        jdbc.update("UPDATE seckill_order SET status=1 WHERE user_id=1");
        jdbc.update("UPDATE seckill_order SET status=3 WHERE user_id=2");
        assertTrue(service.readyToClose(42, 2, 2));
        assertFalse(service.readyToClose(42, 0, 0));
        jdbc.update("UPDATE seckill_kafka_durable_record SET allocation_seq=2 WHERE user_id=1");
        assertFalse(service.readyToClose(42, 2, 2));
        jdbc.update("UPDATE seckill_kafka_durable_record SET allocation_seq=1, state='QUARANTINED' WHERE user_id=1");
        assertFalse(service.readyToClose(42, 2, 2));
    }

    @Test
    void returnConfirmationRequiresOriginalReleasedAllocationAndCancelledOrder() {
        var rows = records(1, 1);
        listener.accept(rows);
        var event = rows.get(0).value();
        assertFalse(service.confirmStockReturn(event));
        service.markReleasedOnCancel("o-1", 1);
        assertFalse(service.confirmStockReturn(event));
        database.jdbc().update("UPDATE seckill_order SET status=2 WHERE user_id=1");
        assertTrue(service.readyToClose(42, 1, 1));
        var stale = event.copy();
        stale.setAllocationVersion(2);
        assertFalse(service.confirmStockReturn(stale));
        assertFalse(service.readyToClose(42, 1, 0));
        assertTrue(service.confirmStockReturn(event));
        assertTrue(service.confirmStockReturn(event));
        assertTrue(service.readyToClose(42, 1, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, 16})
    void commitsOncePerContiguousActivity(int length) {
        var signals = new OrderResultReads(Runnable::run, registry);
        service.attachResultReads(signals);
        listener.accept(records(length));
        verifyRows(16);
        assertEquals(16 / length, transactions.commits);
        var message = records(length).get(0).value();
        var returned = signals.read(message.getActivityId(), message.getUserId(), message.getOrderId(), () -> true);
        assertTrue(returned.toCompletableFuture().isDone());
        assertEquals(1.0, registry.get("mall.order.creation.read").tag("outcome", "direct").counter().count());
    }

    @Test
    void existingOrderUnderDifferentTermsDoesNotAcquireANewAllocation() {
        var jdbc = database.jdbc();
        jdbc.update("""
                INSERT INTO seckill_order(order_id,user_id,activity_id,product_code,status,seckill_price)
                VALUES ('o-1',1,42,'other',1,7.25)
                """);
        var first = records(1, 1).get(0);
        assertEquals(KafkaDurableOrderService.Outcome.QUARANTINED, service.consume(first.value(), 0, 0L));
        assertEquals("ORDER_ID_IDENTITY_CONFLICT", jdbc.queryForObject(
                "SELECT quarantine_reason FROM seckill_kafka_durable_quarantine", String.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record", Integer.class));
        assertEquals("other", jdbc.queryForObject("SELECT product_code FROM seckill_order", String.class));
    }

    @Test
    void duplicateActiveOrderRollsBackNewAuthorityBeforeQuarantineAndNextOffsetCanCommit() {
        var jdbc = database.jdbc();
        jdbc.execute("CREATE UNIQUE INDEX active_buyer ON seckill_order(activity_id,user_id)");
        jdbc.update("INSERT INTO seckill_order(order_id,user_id,activity_id,status) VALUES ('previous',1,42,1)");
        var records = records(2, 2);
        var first = records.get(0);
        for (int i = 0; i < 2; i++) {
            assertEquals(KafkaDurableOrderService.Outcome.QUARANTINED,
                    service.consume(first.value(), first.partition(), first.offset()));
        }
        assertEquals("ALLOCATION_CONFLICT", jdbc.queryForObject(
                "SELECT quarantine_reason FROM seckill_kafka_durable_quarantine", String.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record", Integer.class));
        assertEquals("previous", jdbc.queryForObject("SELECT order_id FROM seckill_order", String.class));
        var next = records.get(1);
        assertEquals(KafkaDurableOrderService.Outcome.CREATED,
                service.consume(next.value(), next.partition(), next.offset()));
        assertEquals("o-2", jdbc.queryForObject("SELECT order_id FROM seckill_kafka_durable_record", String.class));
    }

    @Test
    void lostReplyAfterLargeCommitReplaysFromFirstOffsetAndPreservesOriginalOrders() {
        var rows = largePoll(64, 64);
        transactions.loseReplyAt = 1;
        var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
        assertEquals(0, failure.getIndex());
        assertInstanceOf(TransactionSystemException.class, failure.getCause());
        verifyRows(64);
        verify(reservations, never()).completeBatch(anyLong(), anyList());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        var original = database.jdbc().queryForList("SELECT * FROM seckill_order ORDER BY user_id");
        rebuildConsumer();
        useLargeSegments(64);
        listener.accept(rows);
        verifyRows(64);
        assertEquals(2, transactions.commits);
        assertEquals(1, registry.get("mall.order.kafka_durable.replay_batches").counter().count());
        assertEquals(0, registry.get("mall.order.kafka_durable.created_batches").counter().count());
        assertEquals(original, database.jdbc().queryForList("SELECT * FROM seckill_order ORDER BY user_id"));
        assertEquals(64, registry.get("mall.order.kafka_durable.consume").tag("outcome", "idempotent_replay").counter().count());
    }

    @Test
    void replayRequiresEveryOriginalCoordinateAndPriceAndNeverRecreatesAPaidOrder() {
        var rows = largePoll(64, 64);
        listener.accept(rows);
        var jdbc = database.jdbc();
        assertEquals(1, jdbc.update("UPDATE seckill_order SET status=1, event_flags=0 WHERE user_id=1"));
        assertTrue(service.tryReconcileBatch(rows));
        assertEquals(1, jdbc.queryForObject("SELECT status FROM seckill_order WHERE user_id=1", Integer.class));
        var shifted = new ArrayList<>(rows);
        shifted.set(63, new ConsumerRecord<>("orders", 0, 77L, "42", rows.get(63).value()));
        assertFalse(service.tryReconcileBatch(shifted));
        assertEquals(1, jdbc.update("UPDATE seckill_order SET seckill_price=2.99 WHERE user_id=64"));
        assertFalse(service.tryReconcileBatch(rows));
        assertEquals(1, jdbc.update("UPDATE seckill_order SET seckill_price=2.50 WHERE user_id=64"));
        jdbc.update("INSERT INTO seckill_kafka_durable_quarantine SELECT * FROM seckill_kafka_durable_record WHERE user_id=63");
        assertFalse(service.tryReconcileBatch(rows));
        verify(reservations, times(4)).completeBatch(anyLong(), anyList());
        assertEquals(1, transactions.commits);
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 32, 64, 128, 256})
    void samePartitionPollAmortizesCommitsWithoutExpandingRedisCommands(int limit) {
        var rows = largePoll(256, limit);
        listener.accept(rows);
        verifyRows(256);
        int commits = 256 / limit;
        assertEquals(commits, transactions.commits);
        assertEquals(commits, registry.get("mall.order.kafka_durable.created_batches").counter().count());
        assertEquals(commits, registry.get("mall.order.kafka_durable.above_half_limit_batches").counter().count());
        verify(reservations, times(Math.max(8, commits))).completeBatch(anyLong(), anyList());
    }

    @Test
    void partialFinalChunkAndFailedSecondTransactionKeepExactReplayBoundary() {
        var rows = largePoll(99, 64);
        database.jdbc().execute("ALTER TABLE seckill_order ADD CONSTRAINT reject_second CHECK(user_id <> 95)");
        var failed = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
        assertEquals(64, failed.getIndex());
        verifyRows(64);
        verify(reservations, times(2)).completeBatch(anyLong(), anyList());
        database.jdbc().execute("ALTER TABLE seckill_order DROP CONSTRAINT reject_second");
        listener.accept(rows.subList(failed.getIndex(), rows.size()));
        assertEquals(3, transactions.commits);
        verifyRows(99);
    }

    @Test
    void replayInTheMiddleDoesNotFragmentUnrelatedOrdersIntoSingleCommits() {
        var rows = new ArrayList<>(records(16));
        rows.set(8, new ConsumerRecord<>("orders", 0, 8L, "42", rows.get(0).value().copy()));
        listener.accept(rows);
        verifyRows(15);
        assertEquals(0, database.jdbc().queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_quarantine", Integer.class));
        assertEquals(1, registry.get("mall.order.kafka_durable.consume").tag("outcome", "idempotent_replay").counter().count());
        assertEquals(3, transactions.commits);
    }

    @Test
    void missingShardOrderSurvivesFailedRepairAndRetriesWithTheOriginalAllocation() {
        var env = new MockEnvironment();
        env.setActiveProfiles("sharding");
        service.configureCombinedCheck(env);
        var record = records(16).get(3);
        var message = record.value();
        database.jdbc().update("""
                INSERT INTO seckill_kafka_durable_record(order_id,activity_id,user_id,request_key,admission_epoch,
                    allocation_slot,allocation_version,allocation_seq,stock_bucket,allocation_sig,state,kafka_partition,kafka_offset)
                VALUES ('o-4',42,4,'r-4',1,4,1,4,3,?,'CREATED',0,3)
                """, message.getAllocationSignature());
        assertEquals("PENDING", service.lookupByRequest(42, 4, "r-4").state());
        database.jdbc().execute("ALTER TABLE seckill_order ADD CONSTRAINT block_repair CHECK(user_id <> 4)");
        var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(List.of(record)));
        assertEquals(0, failure.getIndex());
        assertEquals(0, transactions.commits);
        assertEquals("PENDING", service.lookupByRequest(42, 4, "r-4").state());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        database.jdbc().execute("ALTER TABLE seckill_order DROP CONSTRAINT block_repair");
        listener.accept(List.of(record));
        verifyRows(1);
        assertEquals("CREATED", service.lookupByRequest(42, 4, "r-4").state());
        listener.accept(List.of(record));
        verifyRows(1);
        assertEquals(1, registry.get("mall.order.kafka_durable.consume").tag("outcome", "created").counter().count());
        assertEquals(1, registry.get("mall.order.kafka_durable.consume").tag("outcome", "idempotent_replay").counter().count());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void uniquenessConflictInLastRowRollsBackBothTables(int conflict) {
        var rows = records(2, 2);
        var jdbc = database.jdbc();
        if (conflict == 0) {
            jdbc.update("INSERT INTO seckill_order(order_id, user_id, status) VALUES ('o-2', 2, 1)");
        } else if (conflict == 1) {
            jdbc.update("INSERT INTO seckill_kafka_durable_record(order_id) VALUES ('o-2')");
        } else {
            jdbc.update("INSERT INTO seckill_kafka_durable_record(order_id,activity_id,user_id,request_key) VALUES ('other',42,2,'r-2')");
        }
        assertFalse(service.tryCreateBatch(rows));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_order WHERE order_id='o-1'", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record WHERE order_id='o-1'", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT (SELECT COUNT(*) FROM seckill_order)"
                + " + (SELECT COUNT(*) FROM seckill_kafka_durable_record)", Integer.class));
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
    }

    @Test
    void preAckConsumptionChecksOriginalTermsWithoutASecondPayloadWrite() {
        var rows = records(2, 2);
        var original = rows.get(0).value().copy();
        original.setAdmissionEpoch(null);
        original.setAllocationSlot(null);
        original.setAllocationVersion(null);
        original.setAllocationSeq(null);
        original.setStockBucket(null);
        original.setAllocationSignature(null);
        when(reservations.findReservation(42, "o-1")).thenReturn(new ReservationSnapshot(
                "o-1", ReservationState.RESERVED_PENDING, 1, "r-1", 3, 1, 1, 1, 1, -1, -1, original));
        original.setSeckillPrice(BigDecimal.ONE);
        assertFalse(service.tryCreateBatch(rows));
        original.setSeckillPrice(new BigDecimal("2.50"));
        assertTrue(service.tryCreateBatch(rows));
        verifyRows(2);
        assertNull(original.getAllocationSignature());
        assertNull(original.getAdmissionEpoch());
        assertEquals(1, transactions.commits);
    }

    @Test
    void failedWriteRollsBackAllocationsAndOrdersTogether() {
        OrderResultReads reads = mock(OrderResultReads.class);
        service.attachResultReads(reads);
        database.jdbc().execute("ALTER TABLE seckill_order ADD CONSTRAINT reject_third CHECK(user_id <> 3)");
        var rows = records(4);
        var error = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
        assertEquals(0, error.getIndex());
        verifyRows(0);
        assertEquals(0, transactions.commits);
        verify(reads, never()).committed(anyLong(), anyLong(), anyString());
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        database.jdbc().execute("ALTER TABLE seckill_order DROP CONSTRAINT reject_third");
        listener.accept(rows);
        verifyRows(16);
        verify(reads).committed(42L, 1L, "o-1");
    }

    @Test
    void secondRunCommitReplyLostReplaysOnlyUnconfirmedOffsetsWithoutCreatingDuplicates() {
        var rows = records(4);
        transactions.loseReplyAt = 2;
        var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
        assertEquals(4, failure.getIndex());
        assertInstanceOf(TransactionSystemException.class, failure.getCause());
        verifyRows(8);
        verify(reservations, never()).complete(43L, 5L, "r-5", "o-5", 1, 5, 1);
        listener.accept(rows.subList(failure.getIndex(), rows.size()));
        verifyRows(16);
        assertEquals(4, registry.get("mall.order.kafka_durable.consume").tag("outcome", "idempotent_replay").counter().count());
        listener.accept(rows);
        verifyRows(16);
        assertEquals(20, registry.get("mall.order.kafka_durable.consume").tag("outcome", "idempotent_replay").counter().count());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 4})
    void restartFromBrokerOffsetPreservesPaidAndCancelledOrdersAcrossChangedBatchBoundaries(int brokerOffset) {
        var rows = records(16);
        listener.accept(rows.subList(0, 4));
        transactions.loseReplyAt = 2;
        var failure = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows.subList(4, 8)));
        assertEquals(0, failure.getIndex());
        assertInstanceOf(TransactionSystemException.class, failure.getCause());
        verifyRows(8);
        var jdbc = database.jdbc();
        assertEquals(2, jdbc.update("""
                UPDATE seckill_order SET status=1, discount_amount=0.50, pay_amount=2.00, event_flags=0
                WHERE user_id IN (1, 5)
                """));
        assertEquals(2, jdbc.update("""
                UPDATE seckill_order SET status=2, stock_restored=1, event_flags=0 WHERE user_id IN (3, 7)
                """));
        String existing = "SELECT * FROM seckill_order WHERE user_id <= 8 ORDER BY user_id";
        String allocations = "SELECT * FROM seckill_kafka_durable_record WHERE user_id <= 8 ORDER BY user_id";
        var savedOrders = jdbc.queryForList(existing);
        var savedAllocations = jdbc.queryForList(allocations);

        rebuildConsumer();
        listener.accept(rows.subList(brokerOffset, 6));
        listener.accept(rows.subList(6, 12));
        listener.accept(rows.subList(12, 16));
        assertEquals(savedOrders, jdbc.queryForList(existing));
        assertEquals(savedAllocations, jdbc.queryForList(allocations));
        assertEquals(16, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_order", Integer.class));
        assertEquals(16, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record", Integer.class));
        assertEquals(8, jdbc.queryForObject("""
                SELECT COUNT(*) FROM seckill_order o JOIN seckill_kafka_durable_record r ON o.order_id=r.order_id
                WHERE o.user_id BETWEEN 9 AND 16 AND o.user_id=r.user_id AND o.activity_id=r.activity_id
                  AND r.kafka_offset=o.user_id-1 AND r.state='CREATED' AND o.status=0 AND o.event_flags=1
                """, Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_quarantine", Integer.class));
        assertEquals(8 - brokerOffset, registry.get("mall.order.kafka_durable.consume")
                .tag("outcome", "idempotent_replay").counter().count());
    }

    @Test
    void leanAllocationCheckRollsBackPartialConflictBatchAndPreservesPaidAndReleasedOrders() {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.lean-allocation-check", "true"));
        var rows = records(8, 8);
        listener.accept(rows.subList(0, 4));
        verifyRows(4);
        assertEquals(1.0, registry.get("mall.order.kafka_durable.lean_allocation_checks").counter().count());

        var jdbc = database.jdbc();
        assertEquals(1, jdbc.update("""
                UPDATE seckill_order SET status=1, discount_amount=0.50, pay_amount=2.00, event_flags=0
                WHERE user_id=1
                """));
        assertEquals(1, jdbc.update("""
                UPDATE seckill_order SET status=2, stock_restored=1, event_flags=0 WHERE user_id=2
                """));
        assertEquals(1, jdbc.update("UPDATE seckill_kafka_durable_record SET state='RELEASED' WHERE user_id=2"));
        var savedPaid = jdbc.queryForList("SELECT * FROM seckill_order WHERE user_id=1");
        var savedCancelled = jdbc.queryForList("SELECT * FROM seckill_order WHERE user_id=2");

        listener.accept(rows.subList(0, 8));
        assertEquals(savedPaid, jdbc.queryForList("SELECT * FROM seckill_order WHERE user_id=1"));
        assertEquals(savedCancelled, jdbc.queryForList("SELECT * FROM seckill_order WHERE user_id=2"));
        assertEquals(8, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_order", Integer.class));
        assertEquals(8, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_quarantine", Integer.class));
        assertEquals(4.0, registry.get("mall.order.kafka_durable.direct_single_inserts").counter().count());
        assertEquals(3.0, registry.get("mall.order.kafka_durable.consume")
                .tag("outcome", "idempotent_replay").counter().count());
        assertEquals(1.0, registry.get("mall.order.kafka_durable.consume")
                .tag("outcome", "ignored_released").counter().count());
    }

    private void verifyRows(int expected) {
        assertEquals(expected, database.jdbc().queryForObject("SELECT COUNT(*) FROM seckill_order", Integer.class));
        assertEquals(expected, database.jdbc().queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record", Integer.class));
        assertEquals(expected, database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM seckill_order o JOIN seckill_kafka_durable_record r ON r.order_id=o.order_id
                WHERE r.user_id=o.user_id AND r.activity_id=o.activity_id AND r.kafka_offset=o.user_id-1
                  AND r.state='CREATED' AND o.event_flags=1 AND o.pay_amount=2.50
                """, Integer.class));
    }

    private List<ConsumerRecord<String, SeckillOrderMessage>> records(int length) {
        return records(16, length);
    }

    private List<ConsumerRecord<String, SeckillOrderMessage>> largePoll(int count, int limit) {
        var rows = records(count, count);
        var meta = new ActivityMeta("redis-kafka-durable", 1, count, "run-a");
        when(reservations.readMeta(42L)).thenReturn(meta);
        when(reservations.readBatch(anyLong(), anyList())).thenAnswer(call -> {
            List<String> ids = call.getArgument(1);
            assertTrue(ids.size() <= KafkaDurableReservationStore.MAX_BATCH_SIZE);
            return new ReservationBatch(meta, ids.stream().map(id -> reservations.findReservation(42L, id)).toList());
        });
        when(reservations.completeBatch(anyLong(), anyList())).thenAnswer(call -> {
            List<SeckillOrderMessage> messages = call.getArgument(1);
            assertTrue(messages.size() <= KafkaDurableReservationStore.MAX_BATCH_SIZE);
            assertTrue(transactions.commits > 0);
            return true;
        });
        useLargeSegments(limit);
        return rows;
    }

    private void useLargeSegments(int limit) {
        service.configureCombinedCheck(new MockEnvironment()
                .withProperty("mall.order.kafka-durable.batch-redis", "true")
                .withProperty("mall.order.kafka-durable.segment-limit", Integer.toString(limit)));
        listener = new KafkaDurableOrderConsumer.OrderedBatch(new KafkaDurableOrderConsumer(service), registry, limit);
    }

    private List<ConsumerRecord<String, SeckillOrderMessage>> records(int count, int length) {
        return IntStream.rangeClosed(1, count).mapToObj(id -> {
            long activity = 42 + (id - 1) / length % 2;
            var message = new SeckillOrderMessage();
            message.setActivityId(activity);
            message.setUserId((long) id);
            message.setRequestKey("r-" + id);
            message.setOrderId("o-" + id);
            message.setSeckillPrice(new BigDecimal("2.50"));
            message.setProductCode("item");
            message.setQuantity(1);
            message.setCreateTime(LocalDateTime.of(2026, 1, 1, 0, 0));
            message.setAdmissionProtocol(KafkaDurableCredential.PROTOCOL_V1);
            message.setAdmissionEpoch(1L);
            message.setAllocationSlot(id);
            message.setAllocationVersion(1);
            message.setAllocationSeq((long) id);
            message.setStockBucket(3);
            message.setAllocationSignature(KafkaDurableCredential.sign(key, activity, 1, id, 1, message.getOrderId(), id, message.getRequestKey()));
            when(reservations.findReservation(activity, message.getOrderId())).thenReturn(new ReservationSnapshot(
                    message.getOrderId(), ReservationState.KAFKA_ACKED, id, message.getRequestKey(), 3, 1, id, 1, id, 0, id - 1, message.copy()));
            return new ConsumerRecord<>("orders", 0, id - 1L, Long.toString(activity), message);
        }).toList();
    }
}
