package org.kidekdev.springaudit.delivery;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

final class MemoryRepository implements AuditRepository {
    final Set<UUID> ids = ConcurrentHashMap.newKeySet();
    private final Runnable beforeSave;

    MemoryRepository() {
        this(() -> {});
    }

    MemoryRepository(Runnable beforeSave) {
        this.beforeSave = beforeSave;
    }

    @Override
    public void saveBatch(List<SerializedAuditMessage> messages) {
        beforeSave.run();
        messages.forEach(message -> ids.add(message.id()));
    }

    @Override
    public Claim claim(int limit, Duration lease) {
        throw new AssertionError("Recovery must be paused in this test");
    }

    @Override
    public int finish(UUID token, Map<UUID, Delivery> outcomes) {
        throw new AssertionError("Recovery must be paused in this test");
    }
}
