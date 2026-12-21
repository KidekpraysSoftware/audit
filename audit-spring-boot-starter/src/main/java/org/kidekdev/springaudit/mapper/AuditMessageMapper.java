package org.kidekdev.springaudit.mapper;

import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.dto.AuditEvent;
import org.kidekdev.springaudit.dto.AuditMessage;
import org.mapstruct.AnnotateWith;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;

@Mapper(componentModel = MappingConstants.ComponentModel.SPRING)
@AnnotateWith(ConditionOnAuditEnabled.class)
public interface AuditMessageMapper {
    @Mapping(target = "id", expression = "java(event.id())")
    @Mapping(target = "params", expression = "java(event.toParams())")
    AuditMessage toMessage(AuditEvent event);
}
