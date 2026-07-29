package com.boottechsolutions.labsapi.config;

import com.boottechsolutions.labsapi.model.LabEvent;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfig {

    @Value("${SCHEMA_REGISTRY_URL:http://localhost:8081}")
    private String schemaRegistryUrl;

    // ─── Existing JSON producer (unchanged) ──────────────────────────────────

    @Bean
    @Primary
    public ProducerFactory<String, LabEvent> jsonProducerFactory(KafkaProperties props) {
        Map<String, Object> config = new HashMap<>(props.buildProducerProperties(null));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean("jsonKafkaTemplate")
    @Primary
    public KafkaTemplate<String, LabEvent> jsonKafkaTemplate(ProducerFactory<String, LabEvent> jsonProducerFactory) {
        return new KafkaTemplate<>(jsonProducerFactory);
    }

    // ─── New Avro producer ────────────────────────────────────────────────────

    @Bean
    public ProducerFactory<String, com.labs.events.LabEvent> avroProducerFactory(KafkaProperties props) {
        Map<String, Object> config = new HashMap<>(props.buildProducerProperties(null));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // Schema Registry URL — KafkaAvroSerializer registers the schema on first produce
        config.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        // Emit the full schema on first message; subsequent messages send only the schema ID
        config.put(KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean("avroKafkaTemplate")
    public KafkaTemplate<String, com.labs.events.LabEvent> avroKafkaTemplate(
            ProducerFactory<String, com.labs.events.LabEvent> avroProducerFactory) {
        return new KafkaTemplate<>(avroProducerFactory);
    }
}
