package com.boottechsolutions.labssocket.config;

import com.boottechsolutions.labssocket.model.LabEvent;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    @Value("${SCHEMA_REGISTRY_URL:http://localhost:8081}")
    private String schemaRegistryUrl;

    // ─── Existing JSON consumer (Phase 1 — unchanged) ────────────────────────

    @Bean
    @Primary
    public ConsumerFactory<String, LabEvent> jsonConsumerFactory(KafkaProperties props) {
        Map<String, Object> config = new HashMap<>(props.buildConsumerProperties(null));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.boottechsolutions.labssocket.model");
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, LabEvent.class.getName());
        return new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(),
                new JsonDeserializer<>(LabEvent.class, false));
    }

    @Bean("kafkaListenerContainerFactory")
    @Primary
    public ConcurrentKafkaListenerContainerFactory<String, LabEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, LabEvent> jsonConsumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, LabEvent>();
        factory.setConsumerFactory(jsonConsumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    // ─── New Avro consumer (Phase 2) ─────────────────────────────────────────

    @Bean("avroConsumerFactory")
    public ConsumerFactory<String, com.labs.events.LabEvent> avroConsumerFactory(KafkaProperties props) {
        Map<String, Object> config = new HashMap<>(props.buildConsumerProperties(null));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        // true = deserialize to the generated LabEvent SpecificRecord, not GenericRecord
        config.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        // Pass only the config map — factory instantiates KafkaAvroDeserializer from
        // VALUE_DESERIALIZER_CLASS_CONFIG and configures it, avoiding the raw-type inference error.
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean("avroKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, com.labs.events.LabEvent> avroKafkaListenerContainerFactory(
            @org.springframework.beans.factory.annotation.Qualifier("avroConsumerFactory")
            ConsumerFactory<String, com.labs.events.LabEvent> avroConsumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, com.labs.events.LabEvent>();
        factory.setConsumerFactory(avroConsumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
