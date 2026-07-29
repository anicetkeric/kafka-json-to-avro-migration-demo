package com.boottechsolutions.labsapi.event;

import com.boottechsolutions.labsapi.model.LabEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
public class EventProducer {

    private final KafkaTemplate<String, LabEvent>              jsonKafka;
    private final KafkaTemplate<String, com.labs.events.LabEvent> avroKafka;

    @Value("${kafka.topic.lab-events:lab-events}")
    private String jsonTopic;

    @Value("${kafka.topic.lab-events-v2:lab-events.v2}")
    private String avroTopic;

    // Phase 2 gate — set FEATURE_AVRO_ENABLED=true in docker-compose after
    // confirming the labs-socket-avro consumer group is running and at lag=0
    @Value("${feature.avro-enabled:false}")
    private boolean avroEnabled;

    public EventProducer(
            @Qualifier("jsonKafkaTemplate") KafkaTemplate<String, LabEvent> jsonKafka,
            @Qualifier("avroKafkaTemplate") KafkaTemplate<String, com.labs.events.LabEvent> avroKafka) {
        this.jsonKafka = jsonKafka;
        this.avroKafka = avroKafka;
    }

    /**
     * Dual-write: always JSON, conditionally Avro.
     *
     * CORRECTNESS GAP: the two sends are independent — not wrapped in a transaction.
     * If the JSON send succeeds and the Avro send fails, labs-events.v2 falls behind.
     * For this migration window, accept the gap and run verify-parity.sh to detect drift.
     * For financial or audit events, use the transactional outbox pattern instead.
     */
    public void publish(LabEvent event) {
        sendJson(event);
        if (avroEnabled) {
            sendAvro(event);
        }
    }

    private void sendJson(LabEvent event) {
        CompletableFuture<SendResult<String, LabEvent>> future =
                jsonKafka.send(jsonTopic, event.eventId(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("JSON send failed: eventId={} error={}", event.eventId(), ex.getMessage());
            } else {
                log.debug("JSON sent: eventId={} partition={} offset={}",
                        event.eventId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    private void sendAvro(LabEvent event) {
        com.labs.events.LabEvent avroEvent = toAvro(event);
        CompletableFuture<SendResult<String, com.labs.events.LabEvent>> future =
                avroKafka.send(avroTopic, avroEvent.getEventId(), avroEvent);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                // Non-fatal during migration. Log + alert, do not throw.
                log.error("Avro send failed: eventId={} error={} — JSON topic still has the event",
                        event.eventId(), ex.getMessage());
            } else {
                log.debug("Avro sent: eventId={} partition={} offset={}",
                        event.eventId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    private com.labs.events.LabEvent toAvro(LabEvent src) {
        return com.labs.events.LabEvent.newBuilder()
                .setEventId(src.eventId())
                .setType(src.type())
                .setPayload(src.payload())
                .setTimestamp(src.timestamp().toEpochMilli())
                .setSource(src.source())
                .setCouponCode(src.couponCode())
                .build();
    }
}
