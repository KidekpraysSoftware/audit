package org.kidekdev.springaudit.demo.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import jakarta.persistence.LockModeType;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.delivery.Claim;
import org.kidekdev.springaudit.demo.support.DockerAuditLab;
import org.kidekdev.springaudit.demo.support.TestSchema;
import org.kidekdev.springaudit.persistence.AuditEntityMapperImpl;
import org.kidekdev.springaudit.persistence.AuditEventEntity;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.delivery.Delivery.ACKNOWLEDGED;
import static org.kidekdev.springaudit.delivery.Delivery.FAILED;

class AuditRepositoryIT {
    @Test
    void fourWorkersClaimDisjointRowsAndSkipALockedEvent() throws Exception {
        try (var schema = new TestSchema();
             var threads = Executors.newFixedThreadPool(4);
             var entityManager = schema.entityManagerFactory().createEntityManager()) {
            var repository = schema.repository();
            var messages = new LinkedHashMap<UUID, JsonNode>();
            IntStream.range(0, 64).forEach(index -> messages.put(UUID.randomUUID(),
                    JsonNodeFactory.instance.objectNode().put("subject", "согласие %d".formatted(index))));
            repository.saveBatch(messages);
            repository.saveBatch(messages);
            assertEquals(64, schema.count());

            UUID locked = messages.sequencedKeySet().getFirst();
            var lock = entityManager.getTransaction();
            lock.begin();
            List<Claim> claims;
            try {
                assertNotNull(entityManager.find(AuditEventEntity.class, locked, LockModeType.PESSIMISTIC_WRITE));
                var barrier = new CyclicBarrier(4);
                var futures = IntStream.range(0, 4).mapToObj(worker -> threads.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return repository.claim(16, Duration.ofSeconds(30));
                })).toList();
                var result = new ArrayList<Claim>();
                for (var future : futures) {
                    result.add(future.get(8, TimeUnit.SECONDS));
                }
                claims = List.copyOf(result);
                var ids = new HashSet<UUID>();
                for (var claim : claims) {
                    assertFalse(claim.bodies().isEmpty());
                    for (var body : claim.bodies().entrySet()) {
                        assertTrue(ids.add(body.getKey()), "Two workers claimed the same UUID");
                        assertEquals(messages.get(body.getKey()).toString(), body.getValue());
                    }
                }
                assertEquals(63, ids.size());
                assertFalse(ids.contains(locked));
            } finally {
                lock.rollback();
            }
            for (var claim : claims) {
                assertEquals(claim.bodies().size(), repository.finish(claim.token(), claim.bodies().keySet().stream()
                        .collect(Collectors.toMap(Function.identity(), id -> ACKNOWLEDGED))));
            }
            assertEquals(1, schema.count());
            var expired = repository.claim(1, Duration.ZERO);
            var remaining = repository.claim(1, Duration.ofSeconds(30));
            assertEquals(Set.of(locked), expired.bodies().keySet());
            assertEquals(Set.of(locked), remaining.bodies().keySet());
            assertEquals(0, repository.finish(expired.token(), Map.of(locked, ACKNOWLEDGED)));
            assertEquals(0, repository.finish(remaining.token(), Map.of(locked, FAILED)));
            var pendingRetry = entityManager.find(AuditEventEntity.class, locked);
            assertNull(pendingRetry.getClaimToken());
            assertEquals(1, pendingRetry.getFailures());
            DockerAuditLab.eventually(() -> {
                var retry = repository.claim(1, Duration.ofSeconds(30));
                return repository.finish(retry.token(), Map.of(locked, ACKNOWLEDGED)) == 1;
            }, Duration.ofSeconds(5));
            assertEquals(0, schema.count());
            System.out.printf("Four Spring Data JPA workers claimed %s rows without overlap and skipped one locked row%n",
                    claims.stream().map(claim -> claim.bodies().size()).toList());
        }
    }

    @Test
    void retriesAnOverlappingBatchAfterAConcurrentInsertCommits() throws Exception {
        try (var schema = new TestSchema();
             var threads = Executors.newSingleThreadExecutor();
             var entityManager = schema.entityManagerFactory().createEntityManager()) {
            UUID id = UUID.randomUUID();
            var original = JsonNodeFactory.instance.objectNode().put("name", "original").toString();
            Map<UUID, JsonNode> batch = Map.of(
                    id, JsonNodeFactory.instance.objectNode().put("name", "duplicate"),
                    UUID.randomUUID(), JsonNodeFactory.instance.objectNode().put("name", "other"));
            var transaction = entityManager.getTransaction();
            transaction.begin();
            try {
                entityManager.persist(new AuditEntityMapperImpl().toEntity(id, original, Instant.now()));
                entityManager.flush();
                int backendPid = (Integer) entityManager.createNativeQuery("select pg_backend_pid()").getSingleResult();

                var write = threads.submit(() -> schema.repository().saveBatch(batch));
                DockerAuditLab.eventually(() -> schema.isBlockingAnotherConnection(backendPid), Duration.ofSeconds(5));
                transaction.commit();
                write.get(8, TimeUnit.SECONDS);
            } finally {
                if (transaction.isActive()) {
                    transaction.rollback();
                }
            }
            entityManager.clear();
            assertEquals(2, schema.count());
            assertEquals(original, entityManager.find(AuditEventEntity.class, id).getBody());
        }
    }
}
