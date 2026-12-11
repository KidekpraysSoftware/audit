package org.kidekdev.springaudit.persistence;

import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.time.Instant;
import java.util.UUID;

@Mapper
public interface AuditEntityMapper {
    @Mapping(target = "queuedAt", source = "now")
    AuditEventEntity toEntity(UUID id, String body, Instant now);
}
