package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.lang.NonNull;

import java.util.Map;

final class TestKafkaProducerFactory extends DefaultKafkaProducerFactory<String, JsonNode> {
    private final Producer<String, JsonNode> producer;

    TestKafkaProducerFactory(Map<String, Object> settings, Producer<String, JsonNode> producer) {
        super(settings);
        this.producer = producer;
    }

    @Override
    @NonNull
    protected Producer<String, JsonNode> createRawProducer(@NonNull Map<String, Object> rawConfigs) {
        return producer;
    }
}
