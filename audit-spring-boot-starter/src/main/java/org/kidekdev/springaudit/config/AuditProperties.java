package org.kidekdev.springaudit.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;
import java.util.Set;

@Getter
@Setter
@ConfigurationProperties("audit")
public class AuditProperties {
    public enum BackupMode { DB, KAFKA }

    private boolean enabled;
    private BackupMode backupMode = BackupMode.DB;
    @NestedConfigurationProperty
    private final KafkaProperties mainKafka = kafkaProperties();
    @NestedConfigurationProperty
    private final KafkaProperties reserveKafka = kafkaProperties();
    @NestedConfigurationProperty
    private final KafkaProperties backupKafka = backupKafkaProperties();
    private Duration backupKafkaPause = Duration.ofSeconds(10);
    private int capacity = 1_024;
    private int batchSize = 128;
    private int ingressFlushThreshold = 300;
    private Duration lease = Duration.ofSeconds(30);
    private Duration shutdownTimeout = Duration.ofSeconds(30);
    private String databaseSchema = "public";
    private String schemaAction = "validate";
    private int jdbcBatchSize = 32;

    void validate() {
        if (capacity < 1 || batchSize < 1 || ingressFlushThreshold < 0 || ingressFlushThreshold > capacity) {
            throw new IllegalArgumentException("Invalid audit capacity, batch size or ingress flush threshold");
        }
        if (shutdownTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("Invalid audit shutdown timeout");
        }
    }

    void validateDatabase() {
        if (!StringUtils.hasText(databaseSchema) || !Set.of("validate", "update", "none").contains(schemaAction)
                || jdbcBatchSize < 1 || lease.compareTo(Duration.ofSeconds(20)) < 0) {
            throw new IllegalArgumentException("Invalid audit database settings");
        }
    }

    private static KafkaProperties backupKafkaProperties() {
        var properties = kafkaProperties();
        properties.getTemplate().setDefaultTopic("audit-backup");
        properties.getConsumer().setGroupId("audit-backup");
        return properties;
    }

    private static KafkaProperties kafkaProperties() {
        var properties = new KafkaProperties();
        properties.setBootstrapServers(List.of());
        properties.getTemplate().setDefaultTopic("audit");
        return properties;
    }
}
