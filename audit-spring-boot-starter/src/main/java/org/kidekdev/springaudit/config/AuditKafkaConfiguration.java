package org.kidekdev.springaudit.config;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerPausingBackOffHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.ListenerContainerPauseService;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.util.StringUtils;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

@Configuration(proxyBeanMethods = false)
@ConditionOnAuditEnabled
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
        settings.putIfAbsent(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.clamp(deliveryTimeout - linger, 1, 3_000));
        settings.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, 16L * 1024 * 1024);
        // The Kafka producer owns and closes the serializers supplied by the factory.
        //noinspection resource
        return new DefaultKafkaProducerFactory<>(
                settings, StringSerializer::new, () -> new JsonSerializer<JsonNode>().noTypeInfo(), false);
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

    @Configuration(proxyBeanMethods = false)
    @ConditionOnAuditEnabled
    @ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "kafka")
    static class KafkaBackupConfiguration {
        private static final String PREFIX = "audit.backup-kafka";

        @Bean(defaultCandidate = false)
        DefaultKafkaProducerFactory<String, JsonNode> backupKafkaProducerFactory(
                AuditProperties audit, ObjectProvider<SslBundles> sslBundles, Environment environment) {
            var factory = producerFactory(PREFIX, audit.getBackupKafka(),
                    sslBundles.getIfAvailable(), environment);
            factory.setPhysicalCloseTimeout(1);
            return factory;
        }

        @Bean(defaultCandidate = false)
        KafkaTemplate<String, JsonNode> backupKafkaTemplate(AuditProperties audit,
                @Qualifier("backupKafkaProducerFactory") DefaultKafkaProducerFactory<String, JsonNode> factory) {
            return kafkaTemplate(audit.getBackupKafka(), factory);
        }

        @Bean(defaultCandidate = false, destroyMethod = "shutdownNow")
        ExecutorService backupKafkaExecutor() {
            return Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("audit-kafka-backup-", 0).factory());
        }

        @Bean(defaultCandidate = false)
        ThreadPoolTaskScheduler backupKafkaPauseScheduler() {
            var scheduler = new ThreadPoolTaskScheduler();
            scheduler.setThreadNamePrefix("audit-kafka-backup-pause-");
            return scheduler;
        }

        @Bean(defaultCandidate = false)
        KafkaMessageListenerContainer<String, String> backupKafkaConsumer(AuditProperties audit,
                ObjectProvider<SslBundles> sslBundles, KafkaAuditPublisher publisher, Environment environment,
                @Qualifier("backupKafkaPauseScheduler") ThreadPoolTaskScheduler scheduler) {
            long pauseMillis = audit.getBackupKafkaPause().toMillis();
            if (pauseMillis < 1) {
                throw new IllegalArgumentException("Set a positive audit.backup-kafka-pause");
            }

            var kafka = audit.getBackupKafka();
            if (kafka == null || !StringUtils.hasText(kafka.getTemplate().getDefaultTopic())) {
                throw new IllegalArgumentException("Set " + PREFIX + ".template.default-topic");
            }
            var settings = kafka.buildConsumerProperties(sslBundles.getIfAvailable());
            requireBootstrapServers(PREFIX, "consumer", settings, environment);
            var group = (String) settings.get(ConsumerConfig.GROUP_ID_CONFIG);
            if (!StringUtils.hasText(group)) {
                throw new IllegalArgumentException("Set audit.backup-kafka.consumer.group-id");
            }
            settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            settings.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            // The listener waits for an audit ACK before accepting the next record.
            settings.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
            int configuredPollInterval = Integer.parseInt(settings.getOrDefault(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000).toString());
            int minimumPollInterval = Math.toIntExact(publisher.recoveryTimeout().plusSeconds(30).toMillis());
            settings.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, Math.max(configuredPollInterval, minimumPollInterval));

            var properties = new ContainerProperties(kafka.getTemplate().getDefaultTopic());
            properties.setGroupId(group);
            properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
            properties.setPollTimeout(Math.min(pauseMillis, 250));
            properties.setStopImmediate(true);
            properties.setShutdownTimeout(Math.min(audit.getShutdownTimeout().toMillis(), 5_000));

            var factory = new DefaultKafkaConsumerFactory<>(settings, new StringDeserializer(), new StringDeserializer());
            var consumer = new KafkaMessageListenerContainer<>(factory, properties);
            var pauser = new ContainerPausingBackOffHandler(new ListenerContainerPauseService(null, scheduler));
            var handler = new DefaultErrorHandler(null, new FixedBackOff(pauseMillis, FixedBackOff.UNLIMITED_ATTEMPTS), pauser);
            handler.setClassifications(Map.of(), true);
            handler.setAckAfterHandle(false);
            consumer.setCommonErrorHandler(handler);
            return consumer;
        }
    }
}
