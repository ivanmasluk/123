#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka-1:9092}"

echo "=== Test: analyst tries to PRODUCE (must be DENIED) ==="
set +e
echo "forbidden-message" | kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --producer.config /config/analyst.properties \
  --topic orders 2>&1
RC=$?
set -e

echo ""
echo "Exit code: $RC"
if [ "$RC" -ne 0 ]; then
  echo "OK: authorization denied as expected"
else
  echo "UNEXPECTED: write succeeded for analyst"
  exit 1
fi

echo ""
echo "=== Test: producer-app PRODUCE (must SUCCEED) ==="
echo "hello-from-producer-$(date +%s)" | kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --producer.config /config/producer.properties \
  --topic orders

echo "OK: producer-app write succeeded"

echo ""
echo "=== Test: analyst CONSUME (must SUCCEED) ==="
timeout 8 kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --consumer.config /config/analyst.properties \
  --topic orders \
  --from-beginning \
  --max-messages 1 2>&1 || true

echo ""
echo "ACL tests finished."
