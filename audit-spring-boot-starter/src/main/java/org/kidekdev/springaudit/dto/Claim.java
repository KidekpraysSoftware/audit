package org.kidekdev.springaudit.dto;

import java.util.Map;
import java.util.UUID;

public record Claim(UUID token, Map<UUID, String> bodies) {
}
