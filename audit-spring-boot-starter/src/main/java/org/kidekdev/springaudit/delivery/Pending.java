package org.kidekdev.springaudit.delivery;

import java.util.concurrent.CompletableFuture;

record Pending(SerializedAuditMessage message, CompletableFuture<Void> receipt) {
}
