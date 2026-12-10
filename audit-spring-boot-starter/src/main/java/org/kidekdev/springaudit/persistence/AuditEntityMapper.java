package org.kidekdev.springaudit.persistence;

import org.kidekdev.springaudit.delivery.AuditRecord;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.time.Instant;

@Mapper
public interface AuditEntityMapper {
    @Mapping(target = "queuedAt", source = "now")
    @Mapping(target = "eligibleAt", source = "now")
    @Mapping(target = "claimToken", ignore = true)
    @Mapping(target = "failures", ignore = true)
    AuditEventEntity toEntity(AuditRecord event, Instant now);

    AuditRecord toRecord(AuditEventEntity entity);
}
