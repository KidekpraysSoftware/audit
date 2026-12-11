package org.kidekdev.springaudit.delivery;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

record Pending(UUID id, JsonNode payload, CompletableFuture<Void> receipt) {
}
