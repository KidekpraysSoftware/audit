package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.delivery.Lane.LIVE;

class KafkaAuditPublisherTest {
    private final MockProducer<String, JsonNode> main = producer();
    private final MockProducer<String, JsonNode> reserve = producer();
    private final CircuitBreaker mainBreaker = CircuitBreaker.of("test-main",
            CircuitBreakerConfig.custom().minimumNumberOfCalls(4).build());
    private final CircuitBreaker reserveBreaker = CircuitBreaker.ofDefaults("test-reserve");
    private final ExecutorService mainCalls = Executors.newVirtualThreadPerTaskExecutor();
    private final ExecutorService reserveCalls = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore mainLiveSlots = new Semaphore(1);
    private final Semaphore mainRecoverySlots = new Semaphore(2);
    private final Semaphore reserveLiveSlots = new Semaphore(3);
    private final Semaphore reserveRecoverySlots = new Semaphore(4);
    private final List<TestKafkaProducerFactory> factories = new ArrayList<>();
    private final UUID id = UUID.randomUUID();
    private final JsonNode payload = JsonNodeFactory.instance.objectNode().put("serviceName", "согласия");

    @AfterEach
    void closeProducers() {
        factories.forEach(TestKafkaProducerFactory::destroy);
    }

    @Test
    void keepsUuidAndWaitsForReserveAcknowledgementAfterMainFails() throws Exception {
        var publisher = publisher();
        try {
            var result = publisher.send(id, payload, LIVE).orElseThrow().toCompletableFuture();
            await(() -> main.history().size() == 1);
            assertEquals(0, mainLiveSlots.availablePermits());
            assertEquals(1, publisher.inFlight());
            assertTrue(reserve.history().isEmpty());
            assertTrue(main.errorNext(new TimeoutException("Main ACK timed out")));
            await(() -> reserve.history().size() == 1);
            assertEquals(1, mainLiveSlots.availablePermits());
            assertEquals(2, reserveLiveSlots.availablePermits());
            assertEquals("main-audit", main.history().getFirst().topic());
            assertEquals("reserve-audit", reserve.history().getFirst().topic());
            for (var record : List.of(main.history().getFirst(), reserve.history().getFirst())) {
                assertEquals(id.toString(), record.key());
                assertSame(payload, record.value());
                assertEquals(0, record.headers().toArray().length);
            }
            assertFalse(result.isDone());
            assertTrue(reserve.completeNext());
            result.get(5, TimeUnit.SECONDS);
            assertEquals(3, reserveLiveSlots.availablePermits());
            assertEquals(0, publisher.inFlight());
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

    @Test
    void routesDirectlyToReserveAfterTheMainCircuitOpens() throws Exception {
        var publisher = publisher();
        try {
            for (int attempt = 1; attempt <= 4; attempt++) {
                int expectedSends = attempt;
                var result = publisher.send(id, payload, LIVE).orElseThrow().toCompletableFuture();
                await(() -> main.history().size() == expectedSends);
                assertTrue(main.errorNext(new TimeoutException("Main ACK timed out")));
                await(() -> reserve.history().size() == expectedSends);
                assertTrue(reserve.completeNext());
                result.get(5, TimeUnit.SECONDS);
            }
            assertEquals(CircuitBreaker.State.OPEN, mainBreaker.getState());
            assertEquals(CircuitBreaker.State.CLOSED, reserveBreaker.getState());

            var result = publisher.send(id, payload, LIVE).orElseThrow().toCompletableFuture();
            await(() -> reserve.history().size() == 5 || main.history().size() > 4);
            assertEquals(4, main.history().size());
            assertEquals(5, reserve.history().size());
            assertTrue(reserve.completeNext());
            result.get(5, TimeUnit.SECONDS);
            assertEquals(0, publisher.inFlight());
        } finally {
            publisher.close(Duration.ZERO);
        }
    }

    @Test
    void usesBothTemplatesForTheRecoveryTimeout() {
        var publisher = new KafkaAuditPublisher(
                template(main, "main-audit", 700, 2_000),
                template(reserve, "reserve-audit", 900, 3_000), mainBreaker, reserveBreaker, mainCalls, reserveCalls,
                mainLiveSlots, mainRecoverySlots, reserveLiveSlots, reserveRecoverySlots);
        try {
            assertEquals(Duration.ofMillis(7_600), publisher.recoveryTimeout());
        } finally {
            publisher.close(Duration.ZERO);
        }
        assertTrue(mainCalls.isShutdown());
        assertTrue(reserveCalls.isShutdown());
    }

    private KafkaAuditPublisher publisher() {
        return new KafkaAuditPublisher(
                template(main, "main-audit", 1_000, 8_000),
                template(reserve, "reserve-audit", 1_000, 8_000), mainBreaker, reserveBreaker, mainCalls, reserveCalls,
                mainLiveSlots, mainRecoverySlots, reserveLiveSlots, reserveRecoverySlots);
    }

    private KafkaTemplate<String, JsonNode> template(MockProducer<String, JsonNode> producer, String topic,
                                                      long maxBlock, int deliveryTimeout) {
        var factory = new TestKafkaProducerFactory(Map.of(
                ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlock,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeout), producer);
        factories.add(factory);
        var template = new KafkaTemplate<>(factory);
        template.setDefaultTopic(topic);
        template.setProducerListener(null);
        return template;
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
