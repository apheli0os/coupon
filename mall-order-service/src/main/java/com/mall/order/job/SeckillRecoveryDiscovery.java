package com.mall.order.job;

import com.mall.common.constants.RedisKey;
import com.mall.common.seckill.SeckillReservationStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.redisson.Redisson;
import org.redisson.client.RedisClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.client.protocol.RedisCommands;
import org.redisson.client.protocol.decoder.ListScanResult;
import org.redisson.connection.MasterSlaveEntry;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

@Slf4j
@Component
class SeckillRecoveryDiscovery {

    private static final int SHARDS = RedisKey.SECKILL_RECOVERY_CATALOG_SHARDS;
    private static final int PARTITIONS = SHARDS * SeckillReservationStore.RECOVERY_CATALOG_DAYS;
    private static final int CATALOG_PAGE_SIZE = 32;
    private static final int CATALOG_STEPS_PER_PAGE = 4;
    private static final int LEGACY_SCAN_STEPS = 2;
    private static final Pattern DUE_KEY = Pattern.compile("seckill:\\{(-?\\d+)\\}:reservations:due");
    private static final ScanOptions LEGACY_SCAN = ScanOptions.scanOptions()
            .match("seckill:{*}:reservations:due").count(256).build();

    private record LegacyPosition(MasterSlaveEntry entry, RedisClient master, String cursor) { }

    private final SeckillReservationStore reservations;
    private final StringRedisTemplate redis;
    private final Counter malformed;
    private final Counter legacyFailures;
    private final int shardOffset = ThreadLocalRandom.current().nextInt(SHARDS);
    private final String[] after = new String[PARTITIONS];
    private final AtomicReference<List<Long>> legacyPage = new AtomicReference<>(List.of());
    private final Deque<LegacyPosition> legacyPositions = new ArrayDeque<>();
    private final ExecutorService legacyWorker = Executors.newSingleThreadExecutor(task -> {
        Thread thread = new Thread(task, "seckill-legacy-recovery-discovery");
        thread.setDaemon(true);
        return thread;
    });

    private Future<?> legacyScan;
    private Instant catalogDay;
    private int partition;
    private boolean preferLegacy;

    SeckillRecoveryDiscovery(SeckillReservationStore reservations, StringRedisTemplate redis, MeterRegistry registry) {
        this.reservations = reservations;
        this.redis = redis;
        malformed = registry.counter("mall.order.seckill.recovery.discovery.malformed");
        legacyFailures = registry.counter("mall.order.seckill.recovery.legacy.discovery.failures");
    }

    List<Long> nextPage() {
        preferLegacy = !preferLegacy;
        if (preferLegacy) {
            List<Long> activities = legacyPage.getAndSet(List.of());
            if (!activities.isEmpty()) {
                return activities;
            }
        }
        List<Long> activities = catalogPage();
        return activities.isEmpty() ? legacyPage.getAndSet(List.of()) : activities;
    }

    private List<Long> catalogPage() {
        Instant today = Instant.now().truncatedTo(ChronoUnit.DAYS);
        if (!today.equals(catalogDay)) {
            Arrays.fill(after, null);
            catalogDay = today;
            partition = 0;
        }
        Set<Long> activities = new LinkedHashSet<>();
        for (int step = 0; step < CATALOG_STEPS_PER_PAGE && activities.isEmpty(); step++) {
            int current = partition;
            partition = (partition + 1) % PARTITIONS;
            int shard = (shardOffset + current % SHARDS) % SHARDS;
            Instant day = today.minus(current / SHARDS, ChronoUnit.DAYS);
            Set<String> page = reservations.recoveryActivityIds(day, shard, after[current], CATALOG_PAGE_SIZE);
            after[current] = page.size() == CATALOG_PAGE_SIZE ? Collections.max(page) : null;
            for (String id : page) {
                addActivity(activities, id);
            }
        }
        return shuffled(activities);
    }

    @Scheduled(fixedDelayString = "${mall.order.reservation-legacy-scan-ms:1000}", initialDelay = 1000)
    public void scheduleLegacyScan() {
        if (legacyScan == null || legacyScan.isDone()) {
            legacyScan = legacyWorker.submit(this::scanLegacyPage);
        }
    }

    @PreDestroy
    void stopLegacyScan() {
        legacyWorker.shutdownNow();
    }

    void scanLegacyPage() {
        if (!legacyPage.get().isEmpty()) {
            return;
        }
        try {
            List<Long> activities = redis.execute((RedisCallback<List<Long>>) connection ->
                    scanMasters((Redisson) connection.getNativeConnection()));
            if (activities != null) {
                legacyPage.set(activities);
            }
        } catch (RuntimeException e) {
            legacyFailures.increment();
            log.warn("Legacy seckill recovery key discovery failed", e);
        }
    }

    private List<Long> scanMasters(Redisson redisson) {
        var executor = redisson.getCommandExecutor();
        if (legacyPositions.isEmpty()) {
            for (MasterSlaveEntry entry : executor.getConnectionManager().getEntrySet()) {
                legacyPositions.addLast(new LegacyPosition(entry, entry.getClient(), "0"));
            }
        }
        Set<Long> activities = new LinkedHashSet<>();
        for (int step = 0; step < LEGACY_SCAN_STEPS && !legacyPositions.isEmpty(); step++) {
            LegacyPosition position = legacyPositions.removeFirst();
            RedisClient master = position.entry().getClient();
            String cursor = master.equals(position.master()) ? position.cursor() : "0";
            ListScanResult<String> page = executor.get(executor.readAsync(master, position.entry(), StringCodec.INSTANCE, RedisCommands.SCAN,
                    cursor, "MATCH", LEGACY_SCAN.getPattern(), "COUNT", LEGACY_SCAN.getCount()));
            if (!"0".equals(page.getPos())) {
                legacyPositions.addLast(new LegacyPosition(position.entry(), master, page.getPos()));
            }
            for (String key : page.getValues()) {
                var matcher = DUE_KEY.matcher(key);
                if (matcher.matches()) {
                    addActivity(activities, matcher.group(1));
                }
            }
        }
        return shuffled(activities);
    }

    private void addActivity(Set<Long> activities, String id) {
        try {
            activities.add(Long.parseLong(id));
        } catch (NumberFormatException e) {
            malformed.increment();
            log.warn("Invalid seckill recovery activity ID {}", id);
        }
    }

    private static List<Long> shuffled(Set<Long> activityIds) {
        List<Long> activities = new ArrayList<>(activityIds);
        Collections.shuffle(activities, ThreadLocalRandom.current());
        return activities;
    }
}
