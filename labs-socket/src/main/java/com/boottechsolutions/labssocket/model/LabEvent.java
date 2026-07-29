package com.boottechsolutions.labssocket.model;

import java.time.Instant;

/**
 * Domain model for the JSON consumer path (lab-events topic, Phase 1).
 * Phase 2 uses the Avro-generated com.labs.events.LabEvent for lab-events.v2.
 */
public record LabEvent(
        String eventId,
        String type,
        String payload,
        Instant timestamp,
        String source,
        String couponCode
) {}
