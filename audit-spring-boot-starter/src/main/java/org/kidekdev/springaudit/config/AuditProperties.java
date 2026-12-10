package org.kidekdev.springaudit.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

@Getter
@Setter
@ConfigurationProperties("audit")
public class AuditProperties {
    private boolean enabled;
    private String mainBootstrapServers;
    private String reserveBootstrapServers;
    private Map<String, String> mainProperties = new LinkedHashMap<>();
    private Map<String, String> reserveProperties = new LinkedHashMap<>();
    private String topic = "audit";
    private int capacity = 1_024;
    private int batchSize = 128;
    private int ingressFlushThreshold = 300;
    private Duration kafkaMaxBlock = Duration.ofSeconds(1);
    private Duration kafkaDeliveryTimeout = Duration.ofSeconds(8);
    private Duration lease = Duration.ofSeconds(30);
    private Duration shutdownTimeout = Duration.ofSeconds(30);
    private String databaseSchema = "public";
    private String schemaAction = "validate";
    private int jdbcBatchSize = 32;

    void validate() {
        if (!StringUtils.hasText(mainBootstrapServers) || !StringUtils.hasText(reserveBootstrapServers)
                || !StringUtils.hasText(topic)) {
            throw new IllegalArgumentException("Set audit.main-bootstrap-servers, audit.reserve-bootstrap-servers and audit.topic");
        }
        if (capacity < 1 || batchSize < 1 || ingressFlushThreshold < 0 || ingressFlushThreshold > capacity) {
            throw new IllegalArgumentException("Invalid audit capacity, batch size or ingress flush threshold");
        }
        if (kafkaMaxBlock.toMillis() < 1 || kafkaMaxBlock.compareTo(Duration.ofMinutes(1)) > 0
                || kafkaDeliveryTimeout.toMillis() < 1_000 || kafkaDeliveryTimeout.compareTo(Duration.ofMinutes(2)) > 0
                || lease.compareTo(Duration.ofSeconds(20)) < 0 || shutdownTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("Invalid audit Kafka, lease or shutdown timeout");
        }
        if (!StringUtils.hasText(databaseSchema) || !Set.of("validate", "update", "none").contains(schemaAction)
                || jdbcBatchSize < 1) {
            throw new IllegalArgumentException("Invalid audit database settings");
        }
    }
}
