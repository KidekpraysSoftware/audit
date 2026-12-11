package org.kidekdev.springaudit.persistence;

import org.kidekdev.springaudit.delivery.AuditRecord;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.time.Instant;

@Mapper
public interface AuditEntityMapper {
    @Mapping(target = "queuedAt", source = "now")
    AuditEventEntity toEntity(AuditRecord event, Instant now);

    AuditRecord toRecord(AuditEventEntity entity);
}
