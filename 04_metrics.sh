#!/usr/bin/env bash
# Collect minimum 6 operational metrics
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka-1:9092}"
ADMIN_CFG="/config/admin.properties"

echo "========== 1. Under-Replicated Partitions (URP) =========="
echo "Command: kafka-topics.sh --describe | grep -c 'Isr:' mismatch style, or JMX"
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" --describe 2>/dev/null | \
  awk '/Topic: /{t=$2} /Partition:/{p=$2} /Leader:/{l=$2} /Replicas:/{r=$2} /Isr:/{isr=$2; if(r!=isr) print "URP topic="t" partition="p" replicas="r" isr="isr}'
echo "(empty output = 0 URP)"

echo ""
echo "========== 2. ISR / Replica status per partition =========="
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "========== 3. Consumer lag =========="
echo "Command: kafka-consumer-groups.sh --describe"
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --all-groups 2>/dev/null || echo "(no consumer groups yet)"

echo ""
echo "========== 4. Disk / log size (log dirs) =========="
echo "Command: kafka-log-dirs.sh --describe"
kafka-log-dirs.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --json 2>/dev/null | head -c 2000 || echo "(log-dirs not available in this image path)"

echo ""
echo "========== 5. Broker API / request path (broker list) =========="
echo "Command: kafka-broker-api-versions.sh"
kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" 2>&1 | head -20

echo ""
echo "========== 6. Controller status (metadata quorum) =========="
echo "Command: kafka-metadata-quorum.sh --describe --status"
kafka-metadata-quorum.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --status 2>/dev/null || \
  echo "Fallback: check process.roles and controller.quorum.voters in broker config"
echo ""
kafka-metadata-quorum.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --replication 2>/dev/null || true

echo ""
echo "========== Bonus: Cluster nodes =========="
kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" 2>&1 | \
  grep -E "id:|host:" | head -20 || true

echo ""
echo "Metrics collection done."
