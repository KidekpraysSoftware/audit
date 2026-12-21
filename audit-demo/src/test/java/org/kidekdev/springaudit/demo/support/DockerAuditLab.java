package org.kidekdev.springaudit.demo.support;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

public final class DockerAuditLab {
    public static final String MAIN = "127.0.0.1:" + System.getenv().getOrDefault("AUDIT_MAIN_KAFKA_PORT", "39093");
    public static final String RESERVE = "127.0.0.1:" + System.getenv().getOrDefault("AUDIT_RESERVE_KAFKA_PORT", "49093");
    public static final String BACKUP = "127.0.0.1:" + System.getenv().getOrDefault("AUDIT_BACKUP_KAFKA_PORT", "59093");

    private DockerAuditLab() {
    }

    public static String topic() throws Exception {
        String topic = "spring-audit-it-" + UUID.randomUUID();
        try (var main = admin(MAIN); var reserve = admin(RESERVE)) {
            assertNotEquals(main.describeCluster().clusterId().get(8, TimeUnit.SECONDS),
                    reserve.describeCluster().clusterId().get(8, TimeUnit.SECONDS));
            for (Admin cluster : List.of(main, reserve)) {
                createTopic(cluster, topic);
            }
        }
        return topic;
    }

    public static void createBackupTopic(String topic) throws Exception {
        try (var backup = admin(BACKUP)) {
            createTopic(backup, topic);
        }
    }

    private static void createTopic(Admin cluster, String topic) throws Exception {
        var definition = new NewTopic(topic, 3, (short) 1).configs(Map.of("retention.ms", "3600000"));
        cluster.createTopics(List.of(definition)).all().get(10, TimeUnit.SECONDS);
    }

    public static long committedBackupOffsets(String group) throws Exception {
        try (var backup = admin(BACKUP)) {
            return backup.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(8, TimeUnit.SECONDS)
                    .values().stream().mapToLong(OffsetAndMetadata::offset).sum();
        }
    }

    private static Admin admin(String endpoint) {
        return Admin.create(Map.of("bootstrap.servers", endpoint, "default.api.timeout.ms", 8_000,
                "request.timeout.ms", 3_000));
    }

    public static void stop(String... services) throws Exception {
        compose(List.of("stop", "-t", "2"), services);
    }

    public static void start(String... services) throws Exception {
        compose(List.of("up", "-d", "--wait", "--wait-timeout", "45"), services);
    }

    private static void compose(List<String> verb, String[] services) throws Exception {
        var command = new ArrayList<>(List.of("docker", "compose", "--progress", "quiet"));
        command.addAll(verb);
        command.addAll(List.of(services));
        var directory = Path.of(System.getProperty("audit.composeDir", "..")).toAbsolutePath().normalize();
        var process = new ProcessBuilder(command).directory(directory.toFile()).inheritIO().start();
        if (!process.waitFor(55, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("Docker Compose timed out: " + command);
        }
        assertEquals(0, process.exitValue(), "Docker Compose failed: " + command);
    }

    public static Map<UUID, String> scan(String endpoint, String topic) {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", endpoint, "enable.auto.commit", false,
                "default.api.timeout.ms", 8_000, "request.timeout.ms", 3_000),
                new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            var beginning = consumer.beginningOffsets(partitions);
            beginning.forEach(consumer::seek);
            var ends = consumer.endOffsets(partitions);
            var seen = new HashMap<UUID, String>();
            long deadline = System.nanoTime() + Duration.ofSeconds(18).toNanos();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                assertTrue(System.nanoTime() < deadline, "Kafka read did not reach the captured end offsets");
                for (var event : consumer.poll(Duration.ofMillis(200))) {
                    assertEquals(0, event.headers().toArray().length);
                    assertNull(seen.put(UUID.fromString(event.key()), event.value()), "Duplicate Kafka UUID " + event.key());
                }
            }
            return seen;
        }
    }

    @SuppressWarnings("BusyWait") // Integration tests sample external Kafka or PostgreSQL state until the deadline.
    public static void eventually(BooleanSupplier condition, Duration wait) throws InterruptedException {
        long deadline = System.nanoTime() + wait.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Expected audit state was not reached");
            Thread.sleep(100);
        }
    }
}
