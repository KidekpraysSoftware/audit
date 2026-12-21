package org.kidekdev.springaudit.service;

import org.kidekdev.springaudit.dto.AuditStats;
import org.kidekdev.springaudit.enums.AuditCounter;

import java.util.EnumMap;
import java.util.concurrent.atomic.LongAdder;

import static org.kidekdev.springaudit.enums.AuditCounter.BACKUP_KAFKA_ACCEPTED;
import static org.kidekdev.springaudit.enums.AuditCounter.BACKUP_KAFKA_FAILURES;
import static org.kidekdev.springaudit.enums.AuditCounter.DATABASE_ACCEPTED;
import static org.kidekdev.springaudit.enums.AuditCounter.DATABASE_BATCHES;
import static org.kidekdev.springaudit.enums.AuditCounter.DATABASE_FAILURES;
import static org.kidekdev.springaudit.enums.AuditCounter.KAFKA_ACKNOWLEDGED;
import static org.kidekdev.springaudit.enums.AuditCounter.KAFKA_FAILURES;
import static org.kidekdev.springaudit.enums.AuditCounter.RECOVERED;
import static org.kidekdev.springaudit.enums.AuditCounter.REJECTED;

final class AuditStatistics {
    private final EnumMap<AuditCounter, LongAdder> counters = new EnumMap<>(AuditCounter.class);

    AuditStatistics() {
        for (AuditCounter counter : AuditCounter.values()) {
            counters.put(counter, new LongAdder());
        }
    }

    void increment(AuditCounter counter) {
        counters.get(counter).increment();
    }

    void add(AuditCounter counter, long amount) {
        counters.get(counter).add(amount);
    }

    AuditStats snapshot(int pending, int kafkaInFlight) {
        return new AuditStats(sum(KAFKA_ACKNOWLEDGED), sum(DATABASE_ACCEPTED), sum(REJECTED),
                sum(KAFKA_FAILURES), sum(DATABASE_FAILURES), sum(DATABASE_BATCHES), sum(RECOVERED),
                pending, kafkaInFlight, sum(BACKUP_KAFKA_ACCEPTED), sum(BACKUP_KAFKA_FAILURES));
    }

    private long sum(AuditCounter counter) {
        return counters.get(counter).sum();
    }
}
