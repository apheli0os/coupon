import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class KafkaLeaderProbe {
    private static final String TOPIC = "order-failover-probe";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final int BATCH = 8;

    static Properties config() {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", "n1:9092,n2:9092,n3:9092");
        p.setProperty("request.timeout.ms", "3000");
        p.setProperty("default.api.timeout.ms", "10000");
        return p;
    }

    static TopicPartitionInfo partition(Admin admin) throws Exception {
        return admin.describeTopics(List.of(TOPIC)).allTopicNames().get(3, TimeUnit.SECONDS).get(TOPIC).partitions().get(0);
    }

    static int leader(TopicPartitionInfo info) {
        return info.leader() == null ? -1 : info.leader().id();
    }

    static String brokers(List<Node> nodes) {
        return nodes.stream().map(Node::id).sorted().map(String::valueOf).collect(Collectors.joining(","));
    }

    static synchronized void event(Object... parts) {
        System.out.println("DRILL\t" + java.util.Arrays.stream(parts).map(String::valueOf).collect(Collectors.joining("\t")));
        System.out.flush();
    }

    static void require(boolean ok, String reason) {
        if (!ok) throw new IllegalStateException(reason);
    }

    static TopicPartitionInfo create(Admin admin) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        boolean ready = false;
        String previous = "";
        while (System.nanoTime() < deadline) {
            String observed;
            try {
                List<Node> nodes = List.copyOf(admin.describeCluster().nodes().get(3, TimeUnit.SECONDS));
                observed = "registered=" + brokers(nodes);
                if (nodes.size() == 3) {
                    ready = true;
                }
            } catch (Exception issue) {
                observed = issue.getClass().getSimpleName() + "/" + (issue.getCause() == null ? "-" : issue.getCause().getClass().getSimpleName());
            }
            if (!observed.equals(previous)) event("BOOT", observed);
            previous = observed;
            if (ready) break;
            Thread.sleep(200);
        }
        require(ready, "Three brokers not ready");
        NewTopic topic = new NewTopic(TOPIC, Map.of(0, List.of(1, 2, 3)))
                .configs(Map.of("min.insync.replicas", "2", "unclean.leader.election.enable", "false"));
        admin.createTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
        long metadataDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < metadataDeadline) {
            try {
                TopicPartitionInfo p = partition(admin);
                if (leader(p) > 0 && p.isr().size() == 3 && p.replicas().size() == 3) {
                    ConfigEntry minIsr = admin.describeConfigs(Set.of(resource)).all()
                            .get(5, TimeUnit.SECONDS).get(resource).get("min.insync.replicas");
                    require("2".equals(minIsr.value()), "Expected min ISR 2");
                    return p;
                }
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof RetriableException)) throw failure;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("Three replicas did not enter ISR");
    }

    static KafkaProducer<String, String> producer() {
        Properties p = config();
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        p.put("max.block.ms", "20000");
        p.put("delivery.timeout.ms", "30000");
        return new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
    }

    static void write(KafkaProducer<String, String> producer, String phase, Map<String, Long> acknowledged) throws Exception {
        for (int i = 0; i < BATCH; i++) {
            String key = phase + "-" + i;
            event("SEND", key);
            RecordMetadata m = producer.send(new ProducerRecord<>(TOPIC, 0, key, "value-" + key)).get(32, TimeUnit.SECONDS);
            require(m.partition() == 0 && m.hasOffset(), "Missing acknowledgement");
            acknowledged.put(key, m.offset());
            event("ACK", key, m.offset());
        }
    }

    static void watch(Admin admin, int oldLeader) {
        String previous = "";
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(38);
        while (System.nanoTime() < deadline) {
            try {
                TopicPartitionInfo p = partition(admin);
                int current = leader(p);
                String isr = brokers(p.isr());
                String observation = current + "/" + isr;
                if (!observation.equals(previous)) event("OBS", current, isr);
                previous = observation;
                if (current > 0 && current != oldLeader && !p.isr().stream().anyMatch(n -> n.id() == oldLeader) && p.isr().size() == 2) return;
            } catch (Exception e) {
                if (!"unavailable".equals(previous)) event("OBS_ERROR", e.getClass().getSimpleName());
                previous = "unavailable";
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    static void verify(Map<String, Long> expected) throws Exception {
        Properties p = config();
        p.put("enable.auto.commit", "false");
        p.put("isolation.level", "read_committed");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(PARTITION));
            consumer.seekToBeginning(List.of(PARTITION));
            long end = consumer.endOffsets(List.of(PARTITION)).get(PARTITION);
            Set<String> unique = new HashSet<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (consumer.position(PARTITION) < end && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(250))) {
                    require(Long.valueOf(record.offset()).equals(expected.get(record.key()))
                            && ("value-" + record.key()).equals(record.value()) && unique.add(record.key()), "Unexpected key/value/offset");
                    event("READ", record.key(), record.offset());
                }
            }
            require(unique.equals(expected.keySet()) && unique.size() == 2 * BATCH, "Missing acknowledged records");
        }
    }

    public static void main(String[] args) throws Exception {
        try (Admin admin = Admin.create(config()); KafkaProducer<String, String> producer = producer();
             BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            TopicPartitionInfo initial = create(admin);
            Map<String, Long> acknowledged = new HashMap<>();
            write(producer, "before", acknowledged);
            int old = leader(partition(admin));
            require(old == leader(initial), "Leader changed before drill");
            int controller = admin.describeMetadataQuorum().quorumInfo().get(5, TimeUnit.SECONDS).leaderId();
            event("READY", old, brokers(initial.isr()), controller);
            require("WATCH".equals(commands.readLine()), "Missing observation command");
            Thread watcher = new Thread(() -> watch(admin, old));
            watcher.setDaemon(true);
            watcher.start();
            event("WATCHING");
            require("STOPPED".equals(commands.readLine()), "Missing confirmed process death");
            write(producer, "after", acknowledged);
            watcher.join(39000);
            TopicPartitionInfo after = partition(admin);
            require(leader(after) > 0 && leader(after) != old && after.isr().size() == 2
                    && after.isr().stream().noneMatch(n -> n.id() == old), "Survivors did not elect cleanly");
            verify(acknowledged);
            Properties survivors = config();
            survivors.setProperty("bootstrap.servers", after.isr().stream().map(n -> n.host() + ":" + n.port()).collect(Collectors.joining(",")));
            survivors.setProperty("default.api.timeout.ms", "25000");
            try (Admin current = Admin.create(survivors)) {
                int newController = current.describeMetadataQuorum().quorumInfo().get(26, TimeUnit.SECONDS).leaderId();
                require(newController > 0 && newController != old, "No surviving controller");
                event("DONE", leader(after), brokers(after.isr()), newController);
            }
        }
    }
}
