#!/usr/bin/env bash
# migrate.sh — Phase 1: create lab-events.v2 topic and register the Avro schema.
#
# Run ONCE before enabling dual-write (FEATURE_AVRO_ENABLED=true).
# Requires the docker-compose stack to be running.
set -euo pipefail

KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka-1}"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
TOPIC_V1="lab-events"
TOPIC_V2="lab-events.v2"
PARTITIONS="${PARTITIONS:-3}"
REPLICATION="${REPLICATION:-1}"
SCHEMA_FILE="$(dirname "$0")/../labs-api/src/main/avro/lab-event.avsc"

echo "==> Checking Kafka is reachable..."
docker exec "$KAFKA_CONTAINER" kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null
echo "    OK"

echo ""
echo "==> Checking Schema Registry is reachable at $SCHEMA_REGISTRY_URL ..."
curl -sf "$SCHEMA_REGISTRY_URL/subjects" > /dev/null
echo "    OK"

echo ""
echo "==> Partition count of $TOPIC_V1 ..."
V1_PARTITIONS=$(docker exec "$KAFKA_CONTAINER" \
  kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC_V1" 2>/dev/null \
  | grep -oP 'PartitionCount:\s*\K\d+' || echo "$PARTITIONS")
echo "    $TOPIC_V1 has $V1_PARTITIONS partitions — will use same count for $TOPIC_V2"

echo ""
echo "==> Creating topic $TOPIC_V2 ..."
docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic "$TOPIC_V2" \
  --partitions "$V1_PARTITIONS" \
  --replication-factor "$REPLICATION" \
  --if-not-exists \
  --config retention.ms=604800000
echo "    $TOPIC_V2 created (partitions=$V1_PARTITIONS)"

echo ""
echo "==> Registering Avro schema for subject lab-event-value ..."
SCHEMA_JSON=$(python3 -c "
import json, sys
with open('$SCHEMA_FILE') as f:
    schema = json.load(f)
print(json.dumps({'schema': json.dumps(schema)}))
")
RESPONSE=$(curl -sf -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "$SCHEMA_JSON" \
  "$SCHEMA_REGISTRY_URL/subjects/lab-event-value/versions")
SCHEMA_ID=$(echo "$RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
echo "    Schema registered with id=$SCHEMA_ID"

echo ""
echo "==> Verifying schema retrieval ..."
curl -sf "$SCHEMA_REGISTRY_URL/subjects/lab-event-value/versions/latest" | python3 -m json.tool
echo ""

echo "==> Migration Phase 1 complete."
echo "    Next: start labs-socket (labs-socket-avro consumer group will join lab-events.v2)"
echo "    Then: set FEATURE_AVRO_ENABLED=true in docker-compose.yml and redeploy labs-api"
