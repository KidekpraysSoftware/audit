package org.kidekdev.springaudit.delivery;

import java.util.List;
import java.util.UUID;

public record Claim(UUID token, List<SerializedAuditMessage> messages) {
}
