package org.kidekdev.springaudit.demo.support;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.hibernate.SessionFactory;
import org.hibernate.cfg.Configuration;
import org.kidekdev.springaudit.persistence.AuditEventEntity;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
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
    public static final String MAIN = "127.0.0.1:39093";
    public static final String RESERVE = "127.0.0.1:49093";
    private static final String JDBC = "jdbc:postgresql://127.0.0.1:35432/audit";

    private DockerAuditLab() {
    }

    public static String topic() throws Exception {
        String topic = "spring-audit-it-" + UUID.randomUUID();
        try (var main = admin(MAIN); var reserve = admin(RESERVE)) {
            assertNotEquals(main.describeCluster().clusterId().get(8, TimeUnit.SECONDS),
                    reserve.describeCluster().clusterId().get(8, TimeUnit.SECONDS));
            for (Admin cluster : List.of(main, reserve)) {
                var definition = new NewTopic(topic, 3, (short) 1).configs(Map.of("retention.ms", "3600000"));
                cluster.createTopics(List.of(definition)).all().get(10, TimeUnit.SECONDS);
            }
        }
        return topic;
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

    public static Map<UUID, Integer> scan(String endpoint, String topic) {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", endpoint, "enable.auto.commit", false,
                "default.api.timeout.ms", 8_000, "request.timeout.ms", 3_000),
                new StringDeserializer(), new ByteArrayDeserializer())) {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            var beginning = consumer.beginningOffsets(partitions);
            beginning.forEach(consumer::seek);
            var ends = consumer.endOffsets(partitions);
            var seen = new HashMap<UUID, Integer>();
            long deadline = System.nanoTime() + Duration.ofSeconds(18).toNanos();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                assertTrue(System.nanoTime() < deadline, "Kafka read did not reach the captured end offsets");
                for (var event : consumer.poll(Duration.ofMillis(200))) {
                    seen.merge(UUID.fromString(event.key()), 1, Integer::sum);
                }
            }
            return seen;
        }
    }

    public static void eventually(BooleanSupplier condition, Duration wait) throws InterruptedException {
        long deadline = System.nanoTime() + wait.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Expected audit state was not reached");
            Thread.sleep(100);
        }
    }

    public static final class TestSchema implements AutoCloseable {
        private final String name = "audit_it_" + UUID.randomUUID().toString().replace("-", "");
        private final DataSource dataSource = new DriverManagerDataSource(JDBC, "audit", "audit-local");
        private final SessionFactory sessions;

        public TestSchema() {
            var config = new Configuration().addAnnotatedClass(AuditEventEntity.class)
                    .setProperty("hibernate.default_schema", name);
            config.getProperties().put("hibernate.connection.datasource", dataSource);
            sessions = config.buildSessionFactory();
            try {
                sessions.getSchemaManager().exportMappedObjects(true);
            } catch (RuntimeException e) {
                sessions.close();
                throw e;
            }
        }

        public long count() {
            return sessions.fromTransaction(session -> session.createSelectionQuery(
                    "select count(*) from AuditEventEntity", Long.class).getSingleResult());
        }

        public SessionFactory sessions() {
            return sessions;
        }

        public String name() {
            return name;
        }

        public DataSource dataSource() {
            return dataSource;
        }

        @Override
        public void close() {
            try (sessions) {
                sessions.getSchemaManager().dropMappedObjects(true);
            }
        }
    }
}
