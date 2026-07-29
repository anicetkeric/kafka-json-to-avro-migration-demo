package com.boottechsolutions.labssocket;

import com.boottechsolutions.labssocket.consumer.AvroEventConsumer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * Integration test for the Phase 2 Avro consumer.
 *
 * THE TESTING GAP:
 * @EmbeddedKafka starts an in-process Kafka broker but does NOT start a Schema Registry.
 * A naive test that sets SCHEMA_REGISTRY_URL=http://localhost:8081 will fail because
 * KafkaAvroSerializer and KafkaAvroDeserializer both try to reach a real HTTP endpoint.
 *
 * THE FIX:
 * Use schema.registry.url=mock://test — the Confluent schema registry client library
 * intercepts this URL and routes all schema lookups to a thread-safe in-memory registry.
 * The "test" suffix is the registry instance key: producer and consumer in the same JVM
 * using the same key share the same in-memory schema store, so schema registration by the
 * producer is immediately visible to the consumer deserializer.
 */
@SpringBootTest
@EmbeddedKafka(
        partitions = 1,
        topics = {"lab-events.v2"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@TestPropertySource(properties = {
        // Activate the mock:// in-memory registry — no HTTP, no real Schema Registry
        "SCHEMA_REGISTRY_URL=mock://test",
        "kafka.topic.lab-events-v2=lab-events.v2",
        "spring.kafka.consumer.auto-offset-reset=earliest"
})
@DirtiesContext
class AvroConsumerIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    // Mock the WebSocket layer — we only want to assert that the consumer called it
    @MockBean
    private SimpMessagingTemplate messaging;

    @Test
    void avroConsumer_broadcastsEvent_whenValidAvroMessageArrives() throws Exception {
        com.labs.events.LabEvent event = com.labs.events.LabEvent.newBuilder()
                .setEventId("test-avro-001")
                .setType("ORDER_CREATED")
                .setPayload("{\"orderId\":\"test-avro-001\"}")
                .setTimestamp(Instant.now().toEpochMilli())
                .setSource("integration-test")
                .setCouponCode(null)
                .build();

        testAvroTemplate().send("lab-events.v2", event.getEventId(), event).get();

        // Consumer is async — give it up to 5 seconds to process and call the mock
        verify(messaging, timeout(5_000).atLeastOnce())
                .convertAndSend(eq("/topic/events"), any(AvroEventConsumer.AvroEventMessage.class));
    }

    /**
     * Build a test-only Avro producer that uses mock:// schema registry.
     * This producer shares the same in-memory registry instance as the consumer
     * (same mock:// key = "test"), so the schema registered here is visible
     * to the KafkaAvroDeserializer without any HTTP calls.
     */
    private KafkaTemplate<String, com.labs.events.LabEvent> testAvroTemplate() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://test");
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }
}
