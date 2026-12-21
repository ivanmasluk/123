#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka-1:9092}"
ADMIN_CFG="/config/admin.properties"

echo "=== BEFORE failure: topic describe ==="
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "=== Produce a few messages while all brokers up ==="
for i in 1 2 3; do
  echo "pre-fail-msg-$i" | kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --producer.config /config/producer.properties \
    --topic orders
done
echo "Produced 3 messages"

echo ""
echo "=== Stop kafka-3 (simulate node failure) ==="
echo "Run on host: docker stop kafka-3"
echo "(this script expects you already stopped it, or run the docker command)"

if docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^kafka-3$'; then
  docker stop kafka-3
  echo "kafka-3 stopped"
else
  echo "kafka-3 already stopped or docker not available from this context"
fi

sleep 5

echo ""
echo "=== AFTER failure: topic describe (ISR should shrink) ==="
# bootstrap via kafka-1 or kafka-2
kafka-topics.sh --bootstrap-server kafka-1:9092 --command-config "$ADMIN_CFG" \
  --describe --topic orders || \
kafka-topics.sh --bootstrap-server kafka-2:9092 --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "=== Produce while broker-3 is down (pipeline must continue) ==="
for i in 1 2 3; do
  echo "during-fail-msg-$i" | kafka-console-producer.sh \
    --bootstrap-server kafka-1:9092 \
    --producer.config /config/producer.properties \
    --topic orders
done
echo "Produced 3 messages during outage — pipeline alive"

echo ""
echo "=== Start kafka-3 again ==="
if command -v docker >/dev/null 2>&1; then
  docker start kafka-3 || true
  echo "kafka-3 started, waiting for ISR recovery..."
  sleep 20
fi

echo ""
echo "=== AFTER recovery: topic describe (ISR should be full again) ==="
kafka-topics.sh --bootstrap-server kafka-1:9092 --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "Failure drill done."
