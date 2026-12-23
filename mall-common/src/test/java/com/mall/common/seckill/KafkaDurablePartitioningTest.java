package com.mall.common.seckill;

import com.mall.common.constants.RedisKey;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaDurablePartitioningTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void laneStockConservesTotalAndMatchesDisjointSlotOwnership(int lanes) {
        for (int totalStock = 1; totalStock <= 257; totalStock++) {
            int sum = 0;
            int[] perLaneCounts = new int[lanes];
            for (int lane = 0; lane < lanes; lane++) {
                int share = KafkaDurablePartitioning.laneStock(totalStock, lanes, lane);
                sum += share;
                perLaneCounts[lane] = share;
            }
            assertEquals(totalStock, sum);

            int[] actualSlots = new int[lanes];
            for (int slot = 1; slot <= totalStock; slot++) {
                actualSlots[KafkaDurablePartitioning.slotLane(slot, lanes)]++;
            }
            for (int lane = 0; lane < lanes; lane++) {
                assertEquals(perLaneCounts[lane], actualSlots[lane]);
            }

            int base = totalStock / RedisKey.SECKILL_STOCK_BUCKETS;
            int rem = totalStock % RedisKey.SECKILL_STOCK_BUCKETS;
            int[] bucketLaneTotals = new int[lanes];
            for (int b = 0; b < RedisKey.SECKILL_STOCK_BUCKETS; b++) {
                bucketLaneTotals[b % lanes] += base + (b < rem ? 1 : 0);
            }
            for (int lane = 0; lane < lanes; lane++) {
                assertEquals(perLaneCounts[lane], bucketLaneTotals[lane]);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void buyerPartitionMappingIsDistinctPerLaneAndAlignedWithStockBuckets(int lanes) {
        long activityId = 94905L;
        var partitions = KafkaDurablePartitioning.activityPartitions(activityId, lanes, 8);
        assertEquals(lanes, partitions.size());
        assertEquals(lanes, new HashSet<>(partitions).size());

        for (long userId = 1L; userId <= 64L; userId++) {
            int lane = KafkaDurablePartitioning.buyerLane(userId, lanes);
            assertEquals(RedisKey.bucketOf(userId) % lanes, lane);
            int partition = KafkaDurablePartitioning.orderPartition(activityId, userId, lanes, 8);
            assertEquals(lane, KafkaDurablePartitioning.laneForPartition(activityId, partition, lanes, 8));
            int validSlot = lane + 1;
            assertTrue(KafkaDurablePartitioning.matchesOwnership(activityId, userId, validSlot, partition, lanes, 8));
            if (lanes > 1) {
                int wrongSlot = ((lane + 1) % lanes) + 1;
                int wrongPartition = (partition + 1) % 8;
                assertFalse(KafkaDurablePartitioning.matchesOwnership(activityId, userId, wrongSlot, partition, lanes, 8));
                assertFalse(KafkaDurablePartitioning.matchesOwnership(activityId, userId, validSlot, wrongPartition, lanes, 8));
            }
        }
    }

    @Test
    void rejectsInvalidPartitionCountsAndPreservesReclaimedSlotKeyCompatibility() {
        for (int bad : new int[]{0, -1, 3, 5, 6, 7, 16}) {
            assertFalse(KafkaDurablePartitioning.isValidActivityPartitions(bad, 8));
            assertThrows(IllegalArgumentException.class,
                    () -> KafkaDurablePartitioning.requireValidActivityPartitions(bad, 8));
        }
        assertEquals(RedisKey.seckillKafkaDurableReclaimedSlots(42L),
                RedisKey.seckillKafkaDurableReclaimedSlots(42L, 0));
        assertEquals("seckill:{42}:kd:slot:reclaimed:3",
                RedisKey.seckillKafkaDurableReclaimedSlots(42L, 3));
    }
}
