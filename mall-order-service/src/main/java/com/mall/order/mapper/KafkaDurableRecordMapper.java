package com.mall.order.mapper;

import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.SeckillOrderMessage;
import org.apache.ibatis.annotations.Arg;
import org.apache.ibatis.annotations.ConstructorArgs;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Lang;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.util.List;

@Mapper
public interface KafkaDurableRecordMapper {

    record DurableRecord(
            String orderId,
            long activityId,
            long userId,
            String requestKey,
            long admissionEpoch,
            int allocationSlot,
            int allocationVersion,
            long allocationSeq,
            int stockBucket,
            String allocationSig,
            String state,
            Integer kafkaPartition,
            Long kafkaOffset,
            String quarantineReason) { }

    @Select("""
            SELECT NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine
                               WHERE kafka_partition = #{partition} AND kafka_offset = #{offset})
               AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine WHERE order_id = #{orderId})
               AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_record WHERE order_id = #{orderId})
               AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_record
                               WHERE activity_id = #{activityId} AND user_id = #{userId} AND request_key = #{requestKey})
               AND NOT EXISTS (SELECT 1 FROM seckill_release_receipt
                               WHERE user_id = #{userId} AND activity_id = #{activityId} AND order_id = #{orderId})
               AND NOT EXISTS (SELECT 1 FROM seckill_order WHERE order_id = #{orderId})
            """)
    boolean isNewAllocation(@Param("partition") int partition, @Param("offset") long offset,
                            @Param("orderId") String orderId, @Param("activityId") long activityId,
                            @Param("userId") long userId, @Param("requestKey") String requestKey);

    @Select("""
            SELECT NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine
                               WHERE kafka_partition = #{partition} AND kafka_offset = #{offset})
               AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine WHERE order_id = #{orderId})
               AND NOT EXISTS (SELECT 1 FROM seckill_release_receipt
                               WHERE user_id = #{userId} AND activity_id = #{activityId} AND order_id = #{orderId})
            """)
    boolean isNewAllocationLean(@Param("partition") int partition, @Param("offset") long offset,
                                @Param("orderId") String orderId, @Param("activityId") long activityId,
                                @Param("userId") long userId);

    @Lang(DurableBatchLanguageDriver.class)
    @Select("""
            SELECT NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine WHERE (kafka_partition,kafka_offset) IN
                (<rows>(#{r.kafkaPartition},#{r.kafkaOffset})</rows>))
            AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine WHERE order_id IN
                (<rows>#{r.orderId}</rows>))
            AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_record WHERE order_id IN
                (<rows>#{r.orderId}</rows>))
            AND NOT EXISTS (SELECT 1 FROM seckill_release_receipt WHERE (user_id,activity_id,order_id) IN
                (<rows>(#{r.userId},#{r.activityId},#{r.orderId})</rows>))
            """)
    boolean noReplayOrBlockedAllocation(@Param("rows") List<DurableRecord> rows);

    @Lang(DurableBatchLanguageDriver.class)
    @Select("""
            SELECT NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine WHERE (kafka_partition,kafka_offset) IN
                (<rows>(#{r.kafkaPartition},#{r.kafkaOffset})</rows>))
            AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine WHERE order_id IN
                (<rows>#{r.orderId}</rows>))
            AND NOT EXISTS (SELECT 1 FROM seckill_release_receipt WHERE (user_id,activity_id,order_id) IN
                (<rows>(#{r.userId},#{r.activityId},#{r.orderId})</rows>))
            """)
    boolean noBlockedAllocation(@Param("rows") List<DurableRecord> rows);

    @Lang(DurableBatchLanguageDriver.class)
    @Insert("""
            INSERT INTO seckill_kafka_durable_record (
                order_id,activity_id,user_id,request_key,admission_epoch,allocation_slot,allocation_version,
                allocation_seq,stock_bucket,allocation_sig,state,kafka_partition,kafka_offset
            ) VALUES
            <rows>
                (#{r.orderId},#{r.activityId},#{r.userId},#{r.requestKey},#{r.admissionEpoch},#{r.allocationSlot},
                 #{r.allocationVersion},#{r.allocationSeq},#{r.stockBucket},#{r.allocationSig},'CREATED',
                 #{r.kafkaPartition},#{r.kafkaOffset})
            </rows>
            """)
    int insertCreatedBatch(@Param("rows") List<DurableRecord> rows);

    record ReplayProof(String allocationId, String orderId, long activityId, long userId, String requestKey,
                       long epoch, int slot, int version, long sequence, int bucket, String signature,
                       int partition, long offset, String state, String productCode, Long merchantId,
                       int quantity, BigDecimal price, int orderBucket) { }

    @Lang(DurableBatchLanguageDriver.class)
    @Select("""
            SELECT r.order_id AS allocation_id, o.order_id, r.activity_id, r.user_id, r.request_key,
                   r.admission_epoch, r.allocation_slot, r.allocation_version, r.allocation_seq,
                   r.stock_bucket, r.allocation_sig, r.kafka_partition, r.kafka_offset, r.state,
                   o.product_code, o.merchant_id, o.quantity, o.seckill_price, o.stock_bucket AS order_bucket
            FROM seckill_kafka_durable_record r
            JOIN seckill_order o ON o.order_id=r.order_id AND o.user_id=r.user_id AND o.activity_id=r.activity_id
            WHERE r.order_id IN (<rows>#{r.orderId}</rows>)
              AND r.state='CREATED' AND r.kafka_partition IS NOT NULL AND r.kafka_offset IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine q
                              WHERE q.kafka_partition=r.kafka_partition AND q.kafka_offset=r.kafka_offset)
              AND NOT EXISTS (SELECT 1 FROM seckill_kafka_durable_quarantine q WHERE q.order_id=r.order_id)
              AND NOT EXISTS (SELECT 1 FROM seckill_release_receipt x
                              WHERE x.user_id=r.user_id AND x.activity_id=r.activity_id AND x.order_id=r.order_id)
            """)
    List<ReplayProof> replayProofs(@Param("rows") List<SeckillOrderMessage> rows);

    String BY_ORDER_ID = """
            SELECT order_id, activity_id, user_id, request_key, admission_epoch, allocation_slot,
                   allocation_version, allocation_seq, stock_bucket, allocation_sig, state,
                   kafka_partition, kafka_offset, quarantine_reason
            FROM seckill_kafka_durable_record
            WHERE order_id = #{orderId}
            """;

    @Select("""
            SELECT CASE WHEN COUNT(*) = #{sequence} AND COUNT(DISTINCT allocation_seq) = #{sequence}
                       AND COALESCE(MAX(allocation_seq), 0) = #{sequence}
                       AND COALESCE(MIN(allocation_seq), 1) >= 1
                       AND COUNT(CASE WHEN state = 'QUARANTINED' THEN 1 END) = 0
                   THEN 1 ELSE 0 END
            FROM seckill_kafka_durable_record WHERE activity_id = #{id}
            """)
    boolean completeHistory(@Param("id") long id, @Param("sequence") long sequence);

    @Select(BY_ORDER_ID)
    DurableRecord findByOrderId(@Param("orderId") String orderId);

    @Select(BY_ORDER_ID + " FOR UPDATE")
    DurableRecord lockByOrderId(@Param("orderId") String orderId);

    @Select("""
            SELECT order_id, activity_id, user_id, request_key, admission_epoch, allocation_slot,
                   allocation_version, allocation_seq, stock_bucket, allocation_sig, state,
                   kafka_partition, kafka_offset, quarantine_reason
            FROM seckill_kafka_durable_record
            WHERE activity_id = #{activityId} AND user_id = #{userId} AND request_key = #{requestKey}
            """)
    DurableRecord findByRequest(
            @Param("activityId") long activityId,
            @Param("userId") long userId,
            @Param("requestKey") String requestKey);

    @Select("""
            SELECT order_id, state, admission_epoch, allocation_slot, allocation_version,
                   kafka_partition, kafka_offset, quarantine_reason
            FROM (
                SELECT order_id, state, admission_epoch, allocation_slot, allocation_version,
                       kafka_partition, kafka_offset, quarantine_reason, 0 AS source_rank
                FROM seckill_kafka_durable_record
                WHERE activity_id = #{activityId} AND user_id = #{userId} AND request_key = #{requestKey}
                UNION ALL
                (SELECT order_id, _ascii'QUARANTINED' AS state, admission_epoch, allocation_slot, allocation_version,
                        kafka_partition, kafka_offset, quarantine_reason, 1 AS source_rank
                 FROM seckill_kafka_durable_quarantine
                 WHERE activity_id = #{activityId} AND user_id = #{userId} AND request_key = #{requestKey}
                 ORDER BY id DESC LIMIT 1)
            ) AS candidates
            ORDER BY source_rank LIMIT 1
            """)
    @ConstructorArgs({
            @Arg(column = "order_id", javaType = String.class),
            @Arg(column = "state", javaType = String.class),
            @Arg(column = "admission_epoch", javaType = long.class),
            @Arg(column = "allocation_slot", javaType = int.class),
            @Arg(column = "allocation_version", javaType = int.class),
            @Arg(column = "kafka_partition", javaType = Integer.class),
            @Arg(column = "kafka_offset", javaType = Long.class),
            @Arg(column = "quarantine_reason", javaType = String.class)
    })
    KafkaDurableReceiptView findReceiptByRequest(
            @Param("activityId") long activityId,
            @Param("userId") long userId,
            @Param("requestKey") String requestKey);

    @Insert("""
            INSERT INTO seckill_kafka_durable_record (
                order_id, activity_id, user_id, request_key, admission_epoch, allocation_slot,
                allocation_version, allocation_seq, stock_bucket, allocation_sig, state,
                kafka_partition, kafka_offset, quarantine_reason
            ) VALUES (
                #{orderId}, #{activityId}, #{userId}, #{requestKey}, #{admissionEpoch}, #{allocationSlot},
                #{allocationVersion}, #{allocationSeq}, #{stockBucket}, #{allocationSig}, #{state},
                #{kafkaPartition}, #{kafkaOffset}, #{quarantineReason}
            )
            """)
    int insert(
            @Param("orderId") String orderId,
            @Param("activityId") long activityId,
            @Param("userId") long userId,
            @Param("requestKey") String requestKey,
            @Param("admissionEpoch") long admissionEpoch,
            @Param("allocationSlot") int allocationSlot,
            @Param("allocationVersion") int allocationVersion,
            @Param("allocationSeq") long allocationSeq,
            @Param("stockBucket") int stockBucket,
            @Param("allocationSig") String allocationSig,
            @Param("state") String state,
            @Param("kafkaPartition") Integer kafkaPartition,
            @Param("kafkaOffset") Long kafkaOffset,
            @Param("quarantineReason") String quarantineReason);

    @Update("""
            UPDATE seckill_kafka_durable_record
            SET state = 'RELEASED'
            WHERE order_id = #{orderId} AND user_id = #{userId} AND state = 'CREATED'
            """)
    int markReleased(@Param("orderId") String orderId, @Param("userId") long userId);

    @Select("""
            SELECT COUNT(*) FROM seckill_kafka_durable_record
            WHERE activity_id = #{activityId}
            """)
    int countAny(@Param("activityId") long activityId);

    @Select("""
            SELECT COALESCE(MAX(allocation_seq), 0) FROM seckill_kafka_durable_record
            WHERE activity_id = #{activityId}
            """)
    long maxSeqForActivity(@Param("activityId") long activityId);

    @Select("""
            SELECT COUNT(*) FROM seckill_kafka_durable_record
            WHERE activity_id = #{activityId} AND state = 'CREATED'
            """)
    int countCreated(@Param("activityId") long activityId);

    @Select("""
            SELECT COUNT(*) FROM seckill_kafka_durable_record
            WHERE activity_id = #{activityId} AND state = 'QUARANTINED'
            """)
    int countQuarantined(@Param("activityId") long activityId);

    @Insert("""
            INSERT INTO seckill_kafka_durable_quarantine (
                order_id, activity_id, user_id, request_key, admission_epoch, allocation_slot,
                allocation_version, allocation_seq, stock_bucket, allocation_sig,
                kafka_partition, kafka_offset, quarantine_reason
            ) VALUES (
                #{orderId}, #{activityId}, #{userId}, #{requestKey}, #{admissionEpoch}, #{allocationSlot},
                #{allocationVersion}, #{allocationSeq}, #{stockBucket}, #{allocationSig},
                #{kafkaPartition}, #{kafkaOffset}, #{quarantineReason}
            )
            """)
    int insertQuarantine(
            @Param("orderId") String orderId,
            @Param("activityId") long activityId,
            @Param("userId") long userId,
            @Param("requestKey") String requestKey,
            @Param("admissionEpoch") long admissionEpoch,
            @Param("allocationSlot") int allocationSlot,
            @Param("allocationVersion") int allocationVersion,
            @Param("allocationSeq") long allocationSeq,
            @Param("stockBucket") int stockBucket,
            @Param("allocationSig") String allocationSig,
            @Param("kafkaPartition") int kafkaPartition,
            @Param("kafkaOffset") long kafkaOffset,
            @Param("quarantineReason") String quarantineReason);

    @Select("""
            SELECT order_id, activity_id, user_id, request_key, admission_epoch, allocation_slot,
                   allocation_version, allocation_seq, stock_bucket, allocation_sig,
                   'QUARANTINED' AS state, kafka_partition, kafka_offset, quarantine_reason
            FROM seckill_kafka_durable_quarantine
            WHERE kafka_partition = #{kafkaPartition} AND kafka_offset = #{kafkaOffset}
            LIMIT 1
            """)
    DurableRecord findQuarantineByCoordinate(
            @Param("kafkaPartition") int kafkaPartition,
            @Param("kafkaOffset") long kafkaOffset);

    @Select("""
            SELECT order_id, activity_id, user_id, request_key, admission_epoch, allocation_slot,
                   allocation_version, allocation_seq, stock_bucket, allocation_sig,
                   'QUARANTINED' AS state, kafka_partition, kafka_offset, quarantine_reason
            FROM seckill_kafka_durable_quarantine
            WHERE activity_id = #{activityId} AND user_id = #{userId} AND request_key = #{requestKey}
            ORDER BY id DESC
            LIMIT 1
            """)
    DurableRecord findQuarantineByRequest(
            @Param("activityId") long activityId,
            @Param("userId") long userId,
            @Param("requestKey") String requestKey);

    @Select("""
            SELECT quarantine_reason FROM seckill_kafka_durable_quarantine
            WHERE order_id = #{orderId} AND allocation_sig = #{signature}
              AND quarantine_reason IN ('RESERVATION_QUARANTINED', 'ALLOCATION_CONFLICT',
                                        'ORDER_ID_IDENTITY_CONFLICT', 'REQUEST_KEY_ORDER_CONFLICT')
            LIMIT 1
            """)
    String findAllocationQuarantineReason(@Param("orderId") String orderId, @Param("signature") String signature);

    @Select("""
            SELECT COUNT(*) FROM seckill_kafka_durable_quarantine
            WHERE activity_id = #{activityId}
            """)
    int countQuarantineLog(@Param("activityId") long activityId);

    @Select("""
            SELECT COALESCE(MAX(allocation_seq), 0) FROM seckill_kafka_durable_quarantine
            WHERE activity_id = #{activityId}
            """)
    long maxQuarantineSeqForActivity(@Param("activityId") long activityId);
}
