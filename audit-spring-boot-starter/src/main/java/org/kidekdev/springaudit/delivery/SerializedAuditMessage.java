package org.kidekdev.springaudit.delivery;

import java.util.UUID;

public record SerializedAuditMessage(UUID id, String json) {
}
