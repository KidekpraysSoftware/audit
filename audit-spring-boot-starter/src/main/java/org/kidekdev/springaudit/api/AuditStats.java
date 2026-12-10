package org.kidekdev.springaudit.api;

public record AuditStats(long kafkaAcknowledged, long databaseAccepted, long rejected,
                         long kafkaFailures, long databaseFailures, long databaseBatches,
                         long recovered, int pending, int kafkaInFlight) {
}
