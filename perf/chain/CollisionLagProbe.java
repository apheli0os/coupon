import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class CollisionLagProbe {
    private CollisionLagProbe() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            throw new IllegalArgumentException("Expected bootstrap, topic, group, and partition count");
        }
        String bootstrap = args[0];
        String topic = args[1];
        String group = args[2];
        int partitions = Integer.parseInt(args[3]);
        if (partitions < 1 || partitions > 64) {
            throw new IllegalArgumentException("Unsupported partition count");
        }
        var output = System.out;
        System.setOut(System.err);
        List<TopicPartition> list = new ArrayList<>(partitions);
        Map<TopicPartition, OffsetSpec> earliestSpec = new HashMap<>(partitions);
        Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>(partitions);
        for (int p = 0; p < partitions; p++) {
            TopicPartition tp = new TopicPartition(topic, p);
            list.add(tp);
            earliestSpec.put(tp, OffsetSpec.earliest());
            latestSpec.put(tp, OffsetSpec.latest());
        }
        Set<TopicPartition> required = Set.copyOf(list);
        Admin client = Admin.create(Map.of(
                "bootstrap.servers", bootstrap,
                "default.api.timeout.ms", "2000",
                "request.timeout.ms", "1500"));
        try (var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            output.println("ready");
            output.flush();
            String line;
            while ((line = input.readLine()) != null && "read".equals(line)) {
                long tsMs = System.currentTimeMillis();
                try {
                    output.println(sample(client, group, list, required, earliestSpec, latestSpec, tsMs));
                } catch (ExecutionException | TimeoutException | RuntimeException ex) {
                    output.println(unavailable(tsMs));
                }
                output.flush();
            }
        } finally {
            client.close(Duration.ofSeconds(2));
        }
    }

    private static String sample(Admin client, String group, List<TopicPartition> list, Set<TopicPartition> required,
                                 Map<TopicPartition, OffsetSpec> earliestSpec,
                                 Map<TopicPartition, OffsetSpec> latestSpec, long tsMs)
            throws ExecutionException, InterruptedException, TimeoutException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        var groupFuture = client.describeConsumerGroups(List.of(group)).describedGroups().get(group);
        var commitsFuture = client.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata();
        var earliestFuture = client.listOffsets(earliestSpec).all();
        var latestFuture = client.listOffsets(latestSpec).all();
        ConsumerGroupDescription desc = await(groupFuture, deadline);
        Map<TopicPartition, OffsetAndMetadata> commits = await(commitsFuture, deadline);
        Map<TopicPartition, ListOffsetsResultInfo> earliest = await(earliestFuture, deadline);
        Map<TopicPartition, ListOffsetsResultInfo> latest = await(latestFuture, deadline);
        Set<TopicPartition> owned = new HashSet<>();
        desc.members().forEach(member -> owned.addAll(member.assignment().topicPartitions()));
        boolean covered = desc.state() == ConsumerGroupState.STABLE && owned.containsAll(required);
        int size = list.size();
        long[] ends = new long[size];
        long[] committed = new long[size];
        long[] lags = new long[size];
        long totalLag = 0;
        for (int p = 0; p < size; p++) {
            TopicPartition tp = list.get(p);
            ListOffsetsResultInfo firstInfo = earliest.get(tp);
            ListOffsetsResultInfo endInfo = latest.get(tp);
            if (firstInfo == null || endInfo == null) {
                return unavailable(tsMs);
            }
            long first = firstInfo.offset();
            long endVal = endInfo.offset();
            OffsetAndMetadata om = commits.get(tp);
            long next = om == null ? first : om.offset();
            if (first < 0 || next < first || next > endVal) {
                return unavailable(tsMs);
            }
            ends[p] = endVal;
            committed[p] = next;
            lags[p] = endVal - next;
            totalLag += lags[p];
        }
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"available\":true,\"ts_ms\":").append(tsMs)
                .append(",\"covered\":").append(covered)
                .append(",\"total_lag\":").append(totalLag)
                .append(",\"end\":");
        appendArray(sb, ends);
        sb.append(",\"committed\":");
        appendArray(sb, committed);
        sb.append(",\"lag\":");
        appendArray(sb, lags);
        sb.append('}');
        return sb.toString();
    }

    private static String unavailable(long tsMs) {
        return "{\"available\":false,\"ts_ms\":" + tsMs
                + ",\"covered\":false,\"total_lag\":-1,\"end\":[],\"committed\":[],\"lag\":[]}";
    }

    private static void appendArray(StringBuilder sb, long[] values) {
        sb.append('[');
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(values[i]);
        }
        sb.append(']');
    }

    private static <T> T await(KafkaFuture<T> future, long deadline)
            throws ExecutionException, InterruptedException, TimeoutException {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw new TimeoutException("lag_probe_deadline");
        }
        return future.get(left, TimeUnit.NANOSECONDS);
    }
}
