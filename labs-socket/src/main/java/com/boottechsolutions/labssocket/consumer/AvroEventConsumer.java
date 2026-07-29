package com.boottechsolutions.labssocket.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Phase 2 consumer — reads from lab-events.v2 (Avro).
 *
 * Runs under its own consumer group (labs-socket-avro) so it can be started
 * independently of the JSON consumer (labs-socket-group). Both groups coexist
 * during the dual-write window. Once offset lag is confirmed 0 on both and
 * parity checks pass, the JSON consumer can be disabled.
 */
@Component
@Slf4j
public class AvroEventConsumer {

    private final SimpMessagingTemplate messaging;

    public AvroEventConsumer(SimpMessagingTemplate messaging) {
        this.messaging = messaging;
    }

    @KafkaListener(
            topics    = "${kafka.topic.lab-events-v2:lab-events.v2}",
            groupId   = "labs-socket-avro",
            containerFactory = "avroKafkaListenerContainerFactory"
    )
    public void consume(com.labs.events.LabEvent event, Acknowledgment ack) {
        log.info("Avro [labs-socket-avro] eventId={} type={} source={} ts={}",
                event.getEventId(),
                event.getType(),
                event.getSource(),
                Instant.ofEpochMilli(event.getTimestamp()));

        try {
            // Same WebSocket destination as the JSON consumer — downstream clients
            // cannot distinguish which topic path was used.
            messaging.convertAndSend("/topic/events", toMessage(event));
            ack.acknowledge();
        } catch (Exception ex) {
            log.error("Avro consumer processing failed: eventId={}", event.getEventId(), ex);
            // Do not ack — Spring Kafka will redeliver based on retry policy.
        }
    }

    private AvroEventMessage toMessage(com.labs.events.LabEvent event) {
        return new AvroEventMessage(
                event.getEventId(),
                event.getType(),
                event.getPayload(),
                Instant.ofEpochMilli(event.getTimestamp()).toString(),
                event.getSource()
        );
    }

    public record AvroEventMessage(
            String eventId,
            String type,
            String payload,
            String timestamp,
            String source
    ) {}
}
