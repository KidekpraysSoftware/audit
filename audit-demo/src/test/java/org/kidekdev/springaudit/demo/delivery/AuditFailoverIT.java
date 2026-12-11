package org.kidekdev.springaudit.demo.delivery;

import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.api.AuditService;
import org.kidekdev.springaudit.demo.AuditDemoApplication;
import org.kidekdev.springaudit.demo.consent.CreateConsentEvent;
import org.kidekdev.springaudit.demo.support.DockerAuditLab;
import org.kidekdev.springaudit.demo.support.TestSchema;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.MAIN;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.RESERVE;

class AuditFailoverIT {
    @Test
    void deliversToReserveAndRecoversPostgresBacklogWithTheSameUuids() throws Exception {
        String topic = DockerAuditLab.topic();
        try (var schema = new TestSchema();
             var app = new SpringApplicationBuilder(AuditDemoApplication.class).web(WebApplicationType.NONE).run(
                     "--audit.database-schema=" + schema.name(), "--audit.schema-action=validate",
                     "--audit.topic=" + topic, "--audit.kafka-delivery-timeout=2s")) {
            AuditService audit = app.getBean(AuditService.class);
            UUID main = submit(audit);
            assertEquals(Map.of(main, 1), DockerAuditLab.scan(MAIN, topic));

            try {
                DockerAuditLab.stop("kafka-main");
                UUID reserve = submit(audit);
                assertEquals(Map.of(reserve, 1), DockerAuditLab.scan(RESERVE, topic));
                assertEquals(0, audit.stats().databaseAccepted());

                DockerAuditLab.stop("kafka-reserve");
                var backlog = new HashSet<UUID>();
                var receipts = IntStream.range(0, 8).mapToObj(index -> {
                    var event = event();
                    backlog.add(event.id());
                    return audit.audit(event).toCompletableFuture();
                }).toList();
                for (var receipt : receipts) {
                    receipt.get(20, TimeUnit.SECONDS);
                }
                assertEquals(8, schema.count());
                assertEquals(8, audit.stats().databaseAccepted());

                DockerAuditLab.start("kafka-main", "kafka-reserve");
                DockerAuditLab.eventually(() -> schema.count() == 0, Duration.ofSeconds(30));
                DockerAuditLab.eventually(() -> audit.stats().recovered() == 8, Duration.ofSeconds(5));
                var delivered = new HashMap<>(DockerAuditLab.scan(MAIN, topic));
                DockerAuditLab.scan(RESERVE, topic).forEach((id, visits) -> delivered.merge(id, visits, Integer::sum));
                backlog.addAll(Set.of(main, reserve));
                assertEquals(backlog, delivered.keySet());
                assertTrue(delivered.values().stream().allMatch(visits -> visits == 1), "Duplicate audit UUIDs");
                System.out.printf("Kafka failover verified: %d UUIDs, %d recovered, %d duplicates%n",
                        delivered.size(), audit.stats().recovered(), delivered.values().stream().mapToInt(Integer::intValue).sum() - delivered.size());
            } finally {
                DockerAuditLab.start("kafka-main", "kafka-reserve");
            }
        }
    }

    private static UUID submit(AuditService audit) throws Exception {
        var event = event();
        audit.audit(event).toCompletableFuture().get(20, TimeUnit.SECONDS);
        return event.id();
    }

    private static CreateConsentEvent event() {
        return new CreateConsentEvent(UUID.randomUUID(), Instant.now(), UUID.randomUUID());
    }
}
