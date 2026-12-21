package com.mall.order.service;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.seckill.KafkaDurableCredential;
import com.mall.common.seckill.KafkaDurableReservationStore;
import com.mall.common.seckill.KafkaDurableReservationStore.ActivityMeta;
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
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
        when(reservations.readMeta(anyLong())).thenReturn(new ActivityMeta("redis-kafka-durable", 1, 16, "run-a"));
    }

    @AfterEach
    void close() {
        registry.close();
        database.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, 16})
    void commitsOncePerContiguousActivity(int length) {
        listener.accept(records(length));
        verifyRows(16);
        assertEquals(16 / length, transactions.commits);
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

    @Test
    void failedWriteRollsBackAllocationsAndOrdersTogether() {
        database.jdbc().execute("ALTER TABLE seckill_order ADD CONSTRAINT reject_third CHECK(user_id <> 3)");
        var rows = records(4);
        var error = assertThrows(BatchListenerFailedException.class, () -> listener.accept(rows));
        assertEquals(0, error.getIndex());
        verifyRows(0);
        assertEquals(0, transactions.commits);
        verify(reservations, never()).complete(anyLong(), anyLong(), anyString(), anyString(), anyLong(), anyInt(), anyInt());
        database.jdbc().execute("ALTER TABLE seckill_order DROP CONSTRAINT reject_third");
        listener.accept(rows);
        verifyRows(16);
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
        return IntStream.rangeClosed(1, 16).mapToObj(id -> {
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
