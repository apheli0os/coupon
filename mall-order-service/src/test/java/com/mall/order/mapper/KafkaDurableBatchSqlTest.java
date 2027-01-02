package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.mall.order.mapper.KafkaDurableRecordMapper.DurableRecord;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaDurableBatchSqlTest {

    @ParameterizedTest
    @ValueSource(ints = {2, 3, 16, 32})
    void fixedShapePlansDoNotRetainOrderOrBuyerData(int size) {
        var config = new MybatisConfiguration();
        config.addMapper(KafkaDurableRecordMapper.class);
        for (var method : List.of("noReplayOrBlockedAllocation", "insertCreatedBatch")) {
            var statement = config.getMappedStatement(KafkaDurableRecordMapper.class.getName() + "." + method);
            var a = statement.getBoundSql(Map.of("rows", rows(size, 10)));
            var b = statement.getBoundSql(Map.of("rows", rows(size, 200)));
            var bindings = b.getParameterMappings();
            assertEquals(size * (method.equals("noReplayOrBlockedAllocation") ? 7 : 12), bindings.size());
            assertFalse(b.getSql().contains("order'200"));
            assertSame(a.getParameterMappings(), bindings);
            var current = config.newMetaObject(b.getParameterObject());
            assertEquals("order'200", current.getValue("rows[0].orderId"));
            assertEquals(199L + size, current.getValue("rows[" + (size - 1) + "].userId"));
            assertThrows(IllegalArgumentException.class, () -> statement.getBoundSql(Map.of("rows", List.of())));
            assertThrows(IllegalArgumentException.class, () -> statement.getBoundSql(Map.of("rows", rows(33, 1))));
        }
    }

    @Test
    void reusingASizeKeepsReleaseAndQuarantineGuardsAndReliesOnStrictUniqueWrites() {
        try (var database = new DurableOrderDatabase()) {
            checkMappings(database);
        }
    }

    private void checkMappings(DurableOrderDatabase database) {
        var db = database.jdbc();
        var config = new MybatisConfiguration(new Environment("mem", new JdbcTransactionFactory(), database.source()));
        config.addMapper(KafkaDurableRecordMapper.class);
        var sessions = new MybatisSqlSessionFactoryBuilder().build(config);
        var before = rows(2, 10);
        var after = rows(2, 200);
        try (var session = sessions.openSession(false)) {
            var mapper = session.getMapper(KafkaDurableRecordMapper.class);
            assertTrue(mapper.noReplayOrBlockedAllocation(before));
            assertEquals(2, mapper.insertCreatedBatch(before));
            session.commit();
            assertFalse(mapper.noReplayOrBlockedAllocation(before));
            assertThrows(org.apache.ibatis.exceptions.PersistenceException.class, () -> mapper.insertCreatedBatch(before));
            session.rollback();
            assertTrue(mapper.noReplayOrBlockedAllocation(after));
            assertEquals(2, mapper.insertCreatedBatch(after));
            session.rollback();
            assertTrue(mapper.noReplayOrBlockedAllocation(after));
            assertEquals(2, mapper.insertCreatedBatch(after));
            session.commit();
        }

        assertEquals(4, db.queryForObject("SELECT COUNT(*) FROM seckill_kafka_durable_record", Integer.class));
        assertEquals(1, db.queryForObject("""
                SELECT COUNT(*) FROM seckill_kafka_durable_record
                WHERE order_id=? AND activity_id=42 AND user_id=201 AND request_key=? AND admission_epoch=7
                 AND allocation_slot=201 AND allocation_version=3 AND allocation_seq=1201 AND stock_bucket=5
                 AND allocation_sig=? AND state='CREATED' AND kafka_partition=2 AND kafka_offset=5201
                """, Integer.class, "order'201", "req-201", "sig-201"));

        for (int i = 0; i < 6; i++) {
            var pair = rows(2, 400 + i * 10);
            DurableRecord last = pair.get(1);
            String id = last.orderId();
            switch (i) {
                case 0 -> db.update("INSERT INTO seckill_kafka_durable_quarantine(kafka_partition,kafka_offset,order_id)"
                        + " VALUES(2,?,'different')", last.kafkaOffset());
                case 1 -> db.update("INSERT INTO seckill_kafka_durable_quarantine(order_id) VALUES(?)", id);
                case 2 -> db.update("INSERT INTO seckill_kafka_durable_record(order_id) VALUES (?)", id);
                case 3 -> db.update("INSERT INTO seckill_kafka_durable_record(order_id,activity_id,user_id,request_key)"
                        + " VALUES ('other',42,?,?)", last.userId(), last.requestKey());
                case 4 -> db.update("INSERT INTO seckill_release_receipt(user_id,activity_id,order_id) VALUES (?,42,?)", last.userId(), id);
                case 5 -> db.update("INSERT INTO seckill_order(order_id) VALUES (?)", id);
                default -> throw new AssertionError();
            }
            try (var session = sessions.openSession()) {
                var mapper = session.getMapper(KafkaDurableRecordMapper.class);
                if (i == 3 || i == 5) {
                    assertTrue(mapper.noReplayOrBlockedAllocation(pair));
                } else {
                    assertFalse(mapper.noReplayOrBlockedAllocation(pair), "History check " + i);
                }
                boolean leanBlocked = i == 0 || i == 1 || i == 4;
                assertEquals(!leanBlocked, mapper.noBlockedAllocation(pair), "Lean batch check " + i);
                assertEquals(!leanBlocked, mapper.isNewAllocationLean(
                        last.kafkaPartition(), last.kafkaOffset(), id, last.activityId(), last.userId()),
                        "Lean single check " + i);
                assertTrue(mapper.noReplayOrBlockedAllocation(rows(2, 700 + i * 10)));
                assertTrue(mapper.noBlockedAllocation(rows(2, 700 + i * 10)));
            }
        }
    }

    static List<DurableRecord> rows(int count, int start) {
        return IntStream.range(start, start + count)
                .mapToObj(i -> new DurableRecord("order'" + i, 42, i, "req-" + i, 7, i, 3, 1000L + i, 5, "sig-" + i,
                        "CREATED", 2, 5000L + i, null))
                .toList();
    }
}
