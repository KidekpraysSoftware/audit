package org.kidekdev.springaudit.delivery;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface AuditRepository {
    enum Delivery { ACKNOWLEDGED, FAILED, DEFERRED }

    record Claim(UUID token, List<AuditRecord> events) {
    }

    void saveBatch(List<AuditRecord> events);

    Claim claim(int limit, Duration lease);

    int finish(UUID token, Map<UUID, Delivery> outcomes);
}
