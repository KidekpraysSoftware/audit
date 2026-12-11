package org.kidekdev.springaudit.delivery;

import org.kidekdev.springaudit.api.AuditEvent;

import java.util.concurrent.CompletableFuture;

record Pending(AuditEvent event, CompletableFuture<Void> receipt) {
}
