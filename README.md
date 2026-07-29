# Lab: Migrate JSON Topic to Avro Safely — Zero-Downtime Migration on the lab-events Topic


## Prerequisites

- Java 21
- Maven 3.9+
- Docker with Compose v2
- `curl`, `python3` (for migration scripts)
- Phase 1 source code — `spring-kafka-websocket-pipeline-demo`

---

## The Four-Phase Plan

```
Phase 1 — Prepare     Create lab-events.v2 topic. Register Avro schema. Add dependencies.
Phase 2 — Dual-write  Producer writes to both topics simultaneously. Avro flag is off initially.
Phase 3 — Cutover     Start Avro consumer. Enable flag. Monitor both consumer groups at lag=0.
Phase 4 — Clean up    Remove JSON consumer. Remove JSON producer path. Delete lab-events.
```
