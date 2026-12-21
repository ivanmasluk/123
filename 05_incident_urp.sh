#!/usr/bin/env bash
# Reproduce Under-Replicated Partitions by stopping one broker
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka-1:9092}"
ADMIN_CFG="/config/admin.properties"

echo "=== INCIDENT REPRO: Under-Replicated Partitions ==="
echo ""
echo "1. Baseline describe"
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "2. Stop kafka-3 to create URP"
if command -v docker >/dev/null 2>&1; then
  docker stop kafka-3
  echo "kafka-3 stopped"
fi
sleep 8

echo ""
echo "3. Confirm URP (Replicas != ISR)"
kafka-topics.sh --bootstrap-server kafka-1:9092 --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "4. Metrics snapshot during incident"
echo "--- URP check ---"
kafka-topics.sh --bootstrap-server kafka-1:9092 --command-config "$ADMIN_CFG" --describe 2>/dev/null | \
  awk '/Topic: /{t=$2} /Partition:/{p=$2} /Replicas:/{r=$2} /Isr:/{isr=$2; if(r!=isr) print "URP: topic="t" part="p" replicas="r" isr="isr}'

echo ""
echo "5. Recover"
if command -v docker >/dev/null 2>&1; then
  docker start kafka-3
  echo "kafka-3 started, waiting for ISR..."
  sleep 25
fi

echo ""
echo "6. Verify recovery (ISR full again)"
kafka-topics.sh --bootstrap-server kafka-1:9092 --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "Incident reproduction finished. See runbook.md for analysis steps."
