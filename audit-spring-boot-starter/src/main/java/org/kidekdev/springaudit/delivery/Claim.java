package org.kidekdev.springaudit.delivery;

import java.util.Map;
import java.util.UUID;

public record Claim(UUID token, Map<UUID, String> bodies) {
}
