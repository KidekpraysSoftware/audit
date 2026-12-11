package org.kidekdev.springaudit.delivery;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

public interface AuditRepository {
    void saveBatch(Map<UUID, JsonNode> messages);

    Claim claim(int limit, Duration lease);

    int finish(UUID token, Map<UUID, Delivery> outcomes);
}
