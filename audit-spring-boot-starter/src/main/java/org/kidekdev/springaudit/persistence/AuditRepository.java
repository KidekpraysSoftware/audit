package org.kidekdev.springaudit.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import org.kidekdev.springaudit.dto.Claim;
import org.kidekdev.springaudit.enums.Delivery;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

public interface AuditRepository {
    void saveBatch(Map<UUID, JsonNode> messages);

    Claim claim(int limit, Duration lease);

    int finish(UUID token, Map<UUID, Delivery> outcomes);
}
