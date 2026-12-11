package org.kidekdev.springaudit.persistence;

import org.kidekdev.springaudit.delivery.SerializedAuditMessage;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.time.Instant;

@Mapper
public interface AuditEntityMapper {
    @Mapping(target = "queuedAt", source = "now")
    @Mapping(target = "body", source = "message.json")
    AuditEventEntity toEntity(SerializedAuditMessage message, Instant now);

    @Mapping(target = "json", source = "body")
    SerializedAuditMessage toMessage(AuditEventEntity entity);
}
