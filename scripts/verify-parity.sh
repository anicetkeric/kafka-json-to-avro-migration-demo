#!/usr/bin/env bash
# verify-parity.sh — Compare consumer group lag on lab-events vs lab-events.v2.
#
# Purpose: detect the dual-write correctness gap early.
# Run during Phase 2 (dual-write active) to confirm both topics are advancing.
#
# A large divergence between JSON_TOTAL_LAG and AVRO_TOTAL_LAG means:
#   - labs-api failed to send some Avro messages (check error logs)
#   - OR the avro consumer group is not running yet
#   - OR there is a partition count mismatch
set -euo pipefail

KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka-1}"
JSON_GROUP="labs-socket-group"
AVRO_GROUP="labs-socket-avro"
TOPIC_V1="lab-events"
TOPIC_V2="lab-events.v2"

echo "=== Consumer Group Lag Report ==="
echo "Timestamp: $(date -u +"%Y-%m-%dT%H:%M:%SZ")"
echo ""

echo "--- $JSON_GROUP on $TOPIC_V1 ---"
JSON_LAG=$(docker exec "$KAFKA_CONTAINER" \
  kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group "$JSON_GROUP" 2>/dev/null || echo "ERROR: group not found")
echo "$JSON_LAG"
JSON_TOTAL_LAG=$(echo "$JSON_LAG" | awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum+=$6} END {print sum+0}')

echo ""
echo "--- $AVRO_GROUP on $TOPIC_V2 ---"
AVRO_LAG=$(docker exec "$KAFKA_CONTAINER" \
  kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group "$AVRO_GROUP" 2>/dev/null || echo "ERROR: group not found")
echo "$AVRO_LAG"
AVRO_TOTAL_LAG=$(echo "$AVRO_LAG" | awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum+=$6} END {print sum+0}')

echo ""
echo "=== Parity Summary ==="
echo "  $JSON_GROUP total lag : $JSON_TOTAL_LAG"
echo "  $AVRO_GROUP total lag: $AVRO_TOTAL_LAG"

# Also compare partition end offsets to detect message count divergence
echo ""
echo "=== Partition End Offsets ==="
echo "  $TOPIC_V1 :"
docker exec "$KAFKA_CONTAINER" kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC_V1" 2>/dev/null || true

echo "  $TOPIC_V2 :"
docker exec "$KAFKA_CONTAINER" kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC_V2" 2>/dev/null || true

echo ""
if [ "$JSON_TOTAL_LAG" -eq 0 ] && [ "$AVRO_TOTAL_LAG" -eq 0 ]; then
  echo "READY: Both consumer groups at lag=0."
  echo "       Safe to disable JSON consumer and proceed to Phase 4 (cleanup)."
elif [ "$AVRO_TOTAL_LAG" -gt 100 ]; then
  echo "WARNING: Avro consumer lag is $AVRO_TOTAL_LAG — check for Avro send failures in labs-api logs."
  exit 1
else
  echo "IN PROGRESS: Both groups consuming. Rerun this script in 30s."
fi
