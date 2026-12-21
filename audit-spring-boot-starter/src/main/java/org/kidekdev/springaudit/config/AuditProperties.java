package org.kidekdev.springaudit.config;

import lombok.Getter;
import lombok.Setter;
import org.kidekdev.springaudit.enums.BackupMode;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Set;

@Getter
@Setter
@ConfigurationProperties("audit")
public class AuditProperties {
    private boolean enabled;
    private BackupMode backupMode = BackupMode.DB;
    @NestedConfigurationProperty
    private KafkaProperties mainKafka;
    @NestedConfigurationProperty
    private KafkaProperties reserveKafka;
    @NestedConfigurationProperty
    private KafkaProperties backupKafka;
    private Duration backupKafkaPause = Duration.ofSeconds(10);
    private int capacity = 1_024;
    private int batchSize = 128;
    private int ingressFlushThreshold = 300;
    private Duration ingressPollInterval = Duration.ofSeconds(1);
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
        if (ingressPollInterval.toMillis() < 1) {
            throw new IllegalArgumentException("audit.ingress-poll-interval must be at least 1ms");
        }
    }

    void validateDatabase() {
        if (!StringUtils.hasText(databaseSchema) || !Set.of("validate", "update", "none").contains(schemaAction)
                || jdbcBatchSize < 1 || lease.compareTo(Duration.ofSeconds(20)) < 0) {
            throw new IllegalArgumentException("Invalid audit database settings");
        }
    }
}
