package org.kidekdev.springaudit.config;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

@Import(KafkaAuditPublisher.class)
public class AuditKafkaConfiguration {
    private static final int LIVE_LIMIT = 32;
    private static final int RECOVERY_LIMIT = 16;

    private static final CircuitBreakerConfig BREAKER_CONFIG = CircuitBreakerConfig.custom()
            .slidingWindowSize(10).minimumNumberOfCalls(4).failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(10))
            .permittedNumberOfCallsInHalfOpenState(1)
            .ignoreExceptions(RecordTooLargeException.class, SerializationException.class)
            .build();

    @Bean(defaultCandidate = false)
    CircuitBreaker mainCircuitBreaker() {
        return CircuitBreaker.of("main", BREAKER_CONFIG);
    }

    @Bean(defaultCandidate = false)
    CircuitBreaker reserveCircuitBreaker() {
        return CircuitBreaker.of("reserve", BREAKER_CONFIG);
    }

    @Bean(defaultCandidate = false, destroyMethod = "shutdownNow")
    ExecutorService mainKafkaExecutor() {
        return Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("audit-kafka-main-", 0).factory());
    }

    @Bean(defaultCandidate = false, destroyMethod = "shutdownNow")
    ExecutorService reserveKafkaExecutor() {
        return Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("audit-kafka-reserve-", 0).factory());
    }

    @Bean(defaultCandidate = false)
    Semaphore mainLiveSlots() {
        return new Semaphore(LIVE_LIMIT);
    }

    @Bean(defaultCandidate = false)
    Semaphore mainRecoverySlots() {
        return new Semaphore(RECOVERY_LIMIT);
    }

    @Bean(defaultCandidate = false)
    Semaphore reserveLiveSlots() {
        return new Semaphore(LIVE_LIMIT);
    }

    @Bean(defaultCandidate = false)
    Semaphore reserveRecoverySlots() {
        return new Semaphore(RECOVERY_LIMIT);
    }

    @Bean(defaultCandidate = false)
    DefaultKafkaProducerFactory<String, JsonNode> mainKafkaProducerFactory(
            AuditProperties audit, ObjectProvider<SslBundles> sslBundles, Environment environment) {
        return producerFactory("audit.main-kafka", audit.getMainKafka(), sslBundles.getIfAvailable(), environment);
    }

    @Bean(defaultCandidate = false)
    DefaultKafkaProducerFactory<String, JsonNode> reserveKafkaProducerFactory(
            AuditProperties audit, ObjectProvider<SslBundles> sslBundles, Environment environment) {
        return producerFactory("audit.reserve-kafka", audit.getReserveKafka(), sslBundles.getIfAvailable(), environment);
    }

    @Bean(defaultCandidate = false)
    Duration kafkaRecoveryTimeout(
            @Qualifier("mainKafkaProducerFactory") DefaultKafkaProducerFactory<String, JsonNode> mainFactory,
            @Qualifier("reserveKafkaProducerFactory") DefaultKafkaProducerFactory<String, JsonNode> reserveFactory) {
        return Duration.ofMillis(sendBudgetMillis(mainFactory) + sendBudgetMillis(reserveFactory) + 1_000);
    }

    @Bean(defaultCandidate = false)
    KafkaTemplate<String, JsonNode> mainKafkaTemplate(AuditProperties audit,
            @Qualifier("mainKafkaProducerFactory") DefaultKafkaProducerFactory<String, JsonNode> factory) {
        return kafkaTemplate(audit.getMainKafka(), factory);
    }

    @Bean(defaultCandidate = false)
    KafkaTemplate<String, JsonNode> reserveKafkaTemplate(AuditProperties audit,
            @Qualifier("reserveKafkaProducerFactory") DefaultKafkaProducerFactory<String, JsonNode> factory) {
        return kafkaTemplate(audit.getReserveKafka(), factory);
    }

    static DefaultKafkaProducerFactory<String, JsonNode> producerFactory(
            String prefix, KafkaProperties kafka, SslBundles sslBundles, Environment environment) {
        if (kafka == null || !StringUtils.hasText(kafka.getTemplate().getDefaultTopic())) {
            throw new IllegalArgumentException("Set " + prefix + ".template.default-topic");
        }
        var settings = kafka.buildProducerProperties(sslBundles);
        requireBootstrapServers(prefix, "producer", settings, environment);

        long maxBlock = millis(settings, ProducerConfig.MAX_BLOCK_MS_CONFIG, 1_000);
        long deliveryTimeout = millis(settings, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 8_000);
        long linger = millis(settings, ProducerConfig.LINGER_MS_CONFIG, 5);
        if (maxBlock < 1 || maxBlock > 60_000 || deliveryTimeout < 1_000 || deliveryTimeout > 120_000) {
            throw new IllegalArgumentException("Invalid producer timeouts for " + prefix);
        }

        settings.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        settings.put(ProducerConfig.ACKS_CONFIG, "all");
        settings.putIfAbsent(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        settings.putIfAbsent(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        settings.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlock);
        settings.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) deliveryTimeout);
        settings.put(ProducerConfig.LINGER_MS_CONFIG, linger);
        settings.putIfAbsent(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) Math.clamp(deliveryTimeout - linger, 1, 3_000));
        settings.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, 16L * 1024 * 1024);
        return new DefaultKafkaProducerFactory<>(
                settings, new StringSerializer(), new JsonSerializer<JsonNode>().noTypeInfo(), false);
    }

    static void requireBootstrapServers(String prefix, String client, Map<String, Object> settings,
                                        Environment environment) {
        var servers = (List<?>) ConfigDef.parseType(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                settings.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG), ConfigDef.Type.LIST);
        var binder = Binder.get(environment);
        // A bound KafkaProperties object also has Spring Boot's implicit localhost address.
        if (servers == null || servers.isEmpty()
                || !(hasBootstrapServers(binder, prefix) || hasBootstrapServers(binder, prefix + "." + client))) {
            throw new IllegalArgumentException("Set bootstrap-servers for " + prefix + " " + client);
        }
    }

    private static boolean hasBootstrapServers(Binder binder, String prefix) {
        return binder.bind(prefix + ".bootstrap-servers", Bindable.listOf(String.class)).isBound()
                || binder.bind(prefix + ".properties", Bindable.mapOf(String.class, String.class))
                .orElse(Map.of()).containsKey(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
    }

    private static long millis(Map<String, Object> settings, String key, long defaultValue) {
        return (long) ConfigDef.parseType(key, settings.getOrDefault(key, defaultValue), ConfigDef.Type.LONG);
    }

    private static long sendBudgetMillis(DefaultKafkaProducerFactory<String, JsonNode> factory) {
        var settings = factory.getConfigurationProperties();
        return ((Number) settings.get(ProducerConfig.MAX_BLOCK_MS_CONFIG)).longValue()
                + ((Number) settings.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)).longValue();
    }

    static KafkaTemplate<String, JsonNode> kafkaTemplate(
            KafkaProperties kafka, DefaultKafkaProducerFactory<String, JsonNode> factory) {
        var template = new KafkaTemplate<>(factory);
        template.setDefaultTopic(kafka.getTemplate().getDefaultTopic());
        template.setProducerListener(null);
        factory.createProducer().close();
        return template;
    }
}
