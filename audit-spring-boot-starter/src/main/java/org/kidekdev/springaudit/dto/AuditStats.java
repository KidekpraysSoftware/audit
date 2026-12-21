package org.kidekdev.springaudit.dto;

public record AuditStats(long kafkaAcknowledged, long databaseAccepted, long rejected,
                         long kafkaFailures, long databaseFailures, long databaseBatches,
                         long recovered, int pending, int kafkaInFlight, long backupKafkaAccepted,
                         long backupKafkaFailures) {
    public AuditStats(long kafkaAcknowledged, long databaseAccepted, long rejected,
                      long kafkaFailures, long databaseFailures, long databaseBatches,
                      long recovered, int pending, int kafkaInFlight) {
        this(kafkaAcknowledged, databaseAccepted, rejected, kafkaFailures, databaseFailures, databaseBatches,
                recovered, pending, kafkaInFlight, 0, 0);
    }
}
