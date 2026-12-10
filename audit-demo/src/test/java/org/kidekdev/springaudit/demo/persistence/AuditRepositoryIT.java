package org.kidekdev.springaudit.demo.persistence;

import jakarta.persistence.LockModeType;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.delivery.AuditRecord;
import org.kidekdev.springaudit.delivery.AuditRepository;
import org.kidekdev.springaudit.demo.support.DockerAuditLab;
import org.kidekdev.springaudit.persistence.AuditEntityMapperImpl;
import org.kidekdev.springaudit.persistence.AuditEventEntity;
import org.kidekdev.springaudit.persistence.HibernateAuditRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.delivery.AuditRepository.Delivery.ACKNOWLEDGED;

class AuditRepositoryIT {
    @Test
    void fourWorkersClaimDisjointRowsAndSkipALockedEvent() throws Exception {
        try (var schema = new DockerAuditLab.TestSchema();
             var first = repository(schema); var second = repository(schema);
             var third = repository(schema); var fourth = repository(schema);
             var threads = Executors.newFixedThreadPool(4);
             var lockingSession = schema.sessions().openSession()) {
            var events = IntStream.range(0, 64)
                    .mapToObj(index -> new AuditRecord(UUID.randomUUID(), Instant.now(), "test", new byte[]{(byte) index}))
                    .toList();
            first.saveBatch(events);
            second.saveBatch(events);
            assertEquals(64, schema.count());

            UUID locked = events.getFirst().id();
            var lock = lockingSession.beginTransaction();
            List<AuditRepository.Claim> claims;
            try {
                assertNotNull(lockingSession.find(AuditEventEntity.class, locked, LockModeType.PESSIMISTIC_WRITE));
                var barrier = new CyclicBarrier(4);
                var futures = List.of(first, second, third, fourth).stream().map(worker -> threads.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return worker.claim(16, Duration.ofSeconds(30));
                })).toList();
                var result = new java.util.ArrayList<AuditRepository.Claim>();
                for (var future : futures) {
                    result.add(future.get(8, TimeUnit.SECONDS));
                }
                claims = List.copyOf(result);
                var ids = new HashSet<UUID>();
                for (var claim : claims) {
                    assertFalse(claim.events().isEmpty());
                    for (var event : claim.events()) {
                        assertTrue(ids.add(event.id()), "Two workers claimed the same UUID");
                    }
                }
                assertEquals(63, ids.size());
                assertFalse(ids.contains(locked));
            } finally {
                lock.rollback();
            }
            for (var claim : claims) {
                assertEquals(claim.events().size(), first.finish(claim.token(), claim.events().stream()
                        .map(AuditRecord::id).collect(Collectors.toMap(Function.identity(), id -> ACKNOWLEDGED))));
            }
            assertEquals(1, schema.count());
            var remaining = second.claim(1, Duration.ofSeconds(30));
            assertEquals(locked, remaining.events().getFirst().id());
            assertEquals(1, third.finish(remaining.token(), java.util.Map.of(locked, ACKNOWLEDGED)));
            assertEquals(0, schema.count());
            System.out.printf("Four Hibernate workers claimed %s rows without overlap and skipped one locked row%n",
                    claims.stream().map(claim -> claim.events().size()).toList());
        }
    }

    private static HibernateAuditRepository repository(DockerAuditLab.TestSchema schema) {
        var settings = new AuditProperties();
        settings.setDatabaseSchema(schema.name());
        return new HibernateAuditRepository(schema.dataSource(), settings, new AuditEntityMapperImpl());
    }
}
