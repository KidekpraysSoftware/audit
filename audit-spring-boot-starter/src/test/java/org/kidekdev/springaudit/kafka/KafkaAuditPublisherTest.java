package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.config.AuditProperties;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.delivery.Lane.LIVE;

class KafkaAuditPublisherTest {
    private final MockProducer<String, JsonNode> main = producer();
    private final MockProducer<String, JsonNode> reserve = producer();
    private final AuditProperties settings = new AuditProperties();
    private final UUID id = UUID.randomUUID();
    private final JsonNode payload = JsonNodeFactory.instance.objectNode().put("serviceName", "согласия");

    @BeforeEach
    void configureClusters() {
        settings.setMainBootstrapServers("main:9092");
        settings.setReserveBootstrapServers("reserve:9092");
    }

    @Test
    void keepsUuidAndWaitsForReserveAcknowledgementAfterMainFails() throws Exception {
        var publisher = publisher();
        try {
            var result = publisher.send(id, payload, LIVE).orElseThrow().toCompletableFuture();
            await(() -> main.history().size() == 1);
            assertTrue(reserve.history().isEmpty());
            assertTrue(main.errorNext(new TimeoutException("Main ACK timed out")));
            await(() -> reserve.history().size() == 1);
            for (var record : List.of(main.history().getFirst(), reserve.history().getFirst())) {
                assertEquals(id.toString(), record.key());
                assertSame(payload, record.value());
                assertEquals(0, record.headers().toArray().length);
            }
            assertFalse(result.isDone());
            assertTrue(reserve.completeNext());
            result.get(5, TimeUnit.SECONDS);
        } finally {
            publisher.close(Duration.ZERO);
        }
    }

    @Test
    void reportsFailureOnlyAfterBothKafkaAttemptsFail() throws Exception {
        var publisher = publisher();
        try {
            var result = publisher.send(id, payload, LIVE).orElseThrow().toCompletableFuture();
            await(() -> main.history().size() == 1);
            assertTrue(main.errorNext(new TimeoutException("Main down")));
            await(() -> reserve.history().size() == 1);
            assertTrue(reserve.errorNext(new TimeoutException("Reserve down")));
            assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        } finally {
            publisher.close(Duration.ZERO);
        }
    }

    private KafkaAuditPublisher publisher() {
        return new KafkaAuditPublisher(settings, properties -> new TestKafkaProducerFactory(properties,
                "main:9092".equals(properties.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)) ? main : reserve));
    }

    private static MockProducer<String, JsonNode> producer() {
        return new MockProducer<>(false, new StringSerializer(), new JsonSerializer<JsonNode>().noTypeInfo());
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), "Expected an asynchronous Kafka attempt");
    }
}
