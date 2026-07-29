package com.boottechsolutions.labsapi.model;

import java.time.Instant;

public record LabEvent(
        String eventId,
        String type,
        String payload,
        Instant timestamp,
        String source,
        String couponCode
) {
    public LabEvent(String eventId, String type, String payload, Instant timestamp, String source) {
        this(eventId, type, payload, timestamp, source, null);
    }
}
