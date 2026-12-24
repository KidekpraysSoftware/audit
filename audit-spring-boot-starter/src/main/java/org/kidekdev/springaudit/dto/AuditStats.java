package org.kidekdev.springaudit.dto;

public record AuditStats(long kafkaAcknowledged, long rejected, long kafkaFailures,
                         long recovered, int pending, int kafkaInFlight, long backupKafkaAccepted,
                         long backupKafkaFailures) {
}
