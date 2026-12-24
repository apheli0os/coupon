package com.mall.common.seckill;

import com.mall.common.constants.RedisKey;
import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class KafkaDurablePartitioning {

    public static final int DEFAULT_ACTIVITY_PARTITIONS = 1;
    public static final int DEFAULT_TOPIC_PARTITIONS = 8;

    private KafkaDurablePartitioning() {
    }

    public static boolean isValidActivityPartitions(int activityPartitions, int topicPartitions) {
        return topicPartitions >= 1
                && activityPartitions >= 1
                && activityPartitions <= topicPartitions
                && (activityPartitions == 1 || activityPartitions == 2
                || activityPartitions == 4 || activityPartitions == 8)
                && RedisKey.SECKILL_STOCK_BUCKETS % activityPartitions == 0;
    }

    public static int requireValidActivityPartitions(int activityPartitions, int topicPartitions) {
        if (!isValidActivityPartitions(activityPartitions, topicPartitions)) {
            throw new IllegalArgumentException("Kafka durable activity partitions must be 1, 2, 4, or 8 and <= topic partitions");
        }
        return activityPartitions;
    }

    public static int basePartition(long activityId, int topicPartitions) {
        if (topicPartitions < 1) {
            throw new IllegalArgumentException("Topic partitions must be positive");
        }
        byte[] key = Long.toString(activityId).getBytes(StandardCharsets.UTF_8);
        return Utils.toPositive(Utils.murmur2(key)) % topicPartitions;
    }

    public static int buyerLane(long userId, int activityPartitions) {
        if (activityPartitions == 1) {
            return 0;
        }
        return Math.floorMod(userId, activityPartitions);
    }

    public static int slotLane(int slot, int activityPartitions) {
        if (slot < 1) {
            throw new IllegalArgumentException("Allocation slot must be positive");
        }
        if (activityPartitions == 1) {
            return 0;
        }
        return Math.floorMod(slot - 1, activityPartitions);
    }

    public static int orderPartition(long activityId, long userId, int activityPartitions, int topicPartitions) {
        requireValidActivityPartitions(activityPartitions, topicPartitions);
        int base = basePartition(activityId, topicPartitions);
        if (activityPartitions == 1) {
            return base;
        }
        return (base + buyerLane(userId, activityPartitions)) % topicPartitions;
    }

    public static int laneForPartition(long activityId, int partition, int activityPartitions, int topicPartitions) {
        requireValidActivityPartitions(activityPartitions, topicPartitions);
        if (partition < 0 || partition >= topicPartitions) {
            return -1;
        }
        int offset = Math.floorMod(partition - basePartition(activityId, topicPartitions), topicPartitions);
        return offset < activityPartitions ? offset : -1;
    }

    public static int laneStock(int totalStock, int activityPartitions, int lane) {
        if (totalStock < 1 || activityPartitions < 1 || lane < 0 || lane >= activityPartitions) {
            throw new IllegalArgumentException("Invalid lane stock parameters");
        }
        return (totalStock + activityPartitions - 1 - lane) / activityPartitions;
    }

    public static boolean matchesOwnership(long activityId, long userId, int slot, int partition,
                                           int activityPartitions, int topicPartitions) {
        if (slot < 1 || !isValidActivityPartitions(activityPartitions, topicPartitions)) {
            return false;
        }
        if (partition < 0 || partition >= topicPartitions) {
            return false;
        }
        if (activityPartitions == 1) {
            return partition == basePartition(activityId, topicPartitions);
        }
        return buyerLane(userId, activityPartitions) == slotLane(slot, activityPartitions)
                && orderPartition(activityId, userId, activityPartitions, topicPartitions) == partition;
    }

    public static List<Integer> activityPartitions(long activityId, int activityPartitions, int topicPartitions) {
        requireValidActivityPartitions(activityPartitions, topicPartitions);
        int base = basePartition(activityId, topicPartitions);
        var result = new ArrayList<Integer>(activityPartitions);
        for (int lane = 0; lane < activityPartitions; lane++) {
            result.add((base + lane) % topicPartitions);
        }
        return List.copyOf(result);
    }
}
