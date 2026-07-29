package com.boottechsolutions.labsapi.controller;

import com.boottechsolutions.labsapi.event.EventProducer;
import com.boottechsolutions.labsapi.model.LabEvent;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/events")
@RequiredArgsConstructor
public class EventController {

    private final EventProducer eventProducer;

    @PostMapping
    public ResponseEntity<Map<String, String>> publish(@Valid @RequestBody EventRequest request) {
        LabEvent event = new LabEvent(
                UUID.randomUUID().toString(),
                request.type(),
                request.payload(),
                Instant.now(),
                "labs-api",
                request.couponCode()
        );
        eventProducer.publish(event);
        return ResponseEntity.accepted().body(Map.of("eventId", event.eventId()));
    }

    public record EventRequest(
            @NotBlank String type,
            @NotBlank String payload,
            String couponCode
    ) {}
}
