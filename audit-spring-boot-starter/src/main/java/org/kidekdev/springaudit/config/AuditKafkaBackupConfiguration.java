package org.kidekdev.springaudit.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.kidekdev.springaudit.delivery.AuditBackupService;
import org.kidekdev.springaudit.kafka.KafkaAuditBackupService;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerPausingBackOffHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.ListenerContainerPauseService;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.util.StringUtils;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "kafka")
class AuditKafkaBackupConfiguration {
    private static final String PREFIX = "audit.backup-kafka";

    @Bean(defaultCandidate = false)
    DefaultKafkaProducerFactory<String, JsonNode> backupKafkaProducerFactory(
            AuditProperties audit, ObjectProvider<SslBundles> sslBundles, Environment environment) {
        var factory = AuditKafkaConfiguration.producerFactory(PREFIX, audit.getBackupKafka(),
                sslBundles.getIfAvailable(), environment);
        factory.setPhysicalCloseTimeout(1);
        return factory;
    }

    @Bean(defaultCandidate = false)
    KafkaTemplate<String, JsonNode> backupKafkaTemplate(AuditProperties audit,
            @Qualifier("backupKafkaProducerFactory") DefaultKafkaProducerFactory<String, JsonNode> factory) {
        return AuditKafkaConfiguration.kafkaTemplate(audit.getBackupKafka(), factory);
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
        AuditKafkaConfiguration.requireBootstrapServers(PREFIX, "consumer", settings, environment);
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

    @Bean
    AuditBackupService kafkaAuditBackupService(
            @Qualifier("backupKafkaTemplate") KafkaTemplate<String, JsonNode> template,
            @Qualifier("backupKafkaConsumer") KafkaMessageListenerContainer<String, String> backupKafkaConsumer,
            KafkaAuditPublisher publisher, ObjectMapper json,
            @Qualifier("backupKafkaExecutor") ExecutorService writes) {
        return new KafkaAuditBackupService(template, backupKafkaConsumer, publisher, json, writes);
    }
}
