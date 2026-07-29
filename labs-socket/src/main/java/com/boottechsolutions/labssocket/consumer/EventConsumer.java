package com.boottechsolutions.labssocket.consumer;

import com.boottechsolutions.labssocket.model.LabEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

/**
 * Phase 1 JSON consumer — reads from lab-events (JSON).
 *
 * Kept active during the dual-write window (Phase 2 and Phase 3).
 * Disabled in Phase 3 cutover by setting autoStartup = "false"
 * after verify-parity.sh confirms labs-socket-avro is at lag=0.
 * Removed entirely in Phase 4 cleanup.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class EventConsumer {

    private final SimpMessagingTemplate messaging;

    @KafkaListener(
            topics           = "${kafka.topic.lab-events:lab-events}",
            groupId          = "labs-socket-group",
            containerFactory = "kafkaListenerContainerFactory",
            // Phase 3 cutover: change to autoStartup = "false" after parity confirmed
            autoStartup      = "true"
    )
    public void consume(LabEvent event, Acknowledgment ack) {
        log.info("JSON [labs-socket-group] eventId={} type={} source={}",
                event.eventId(), event.type(), event.source());

        try {
            messaging.convertAndSend("/topic/events", event);
            ack.acknowledge();
        } catch (Exception ex) {
            log.error("Processing failed: eventId={}", event.eventId(), ex);
        }
    }
}
