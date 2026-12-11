package org.kidekdev.springaudit.delivery;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface AuditRepository {
    void saveBatch(List<SerializedAuditMessage> messages);

    Claim claim(int limit, Duration lease);

    int finish(UUID token, Map<UUID, Delivery> outcomes);
}
