package org.kidekdev.springaudit.demo.consent;

import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.demo.dto.CreateConsentEvent;
import org.kidekdev.springaudit.service.AuditService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletionStage;

@RestController
@ConditionOnAuditEnabled
final class ConsentController {
    private final AuditService audit;

    ConsentController(AuditService audit) {
        this.audit = audit;
    }

    @PostMapping("/consents/{consentId}")
    CompletionStage<ResponseEntity<Void>> create(@PathVariable UUID consentId,
                                                  @RequestHeader(name = "Idempotency-Key", required = false) UUID key) {
        UUID id = key == null ? UUID.randomUUID() : key;
        return audit.audit(new CreateConsentEvent(id, Instant.now(), consentId))
                .handle((ignored, failure) -> ResponseEntity.status(failure == null ? HttpStatus.ACCEPTED : HttpStatus.SERVICE_UNAVAILABLE)
                        .header("Audit-Event-Id", id.toString()).build());
    }
}
