#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka-1:9092}"
ADMIN_CFG="/config/admin.properties"

echo "=== Waiting for cluster ==="
for i in $(seq 1 30); do
  if kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" --list >/dev/null 2>&1; then
    echo "Cluster is ready"
    break
  fi
  echo "waiting... ($i)"
  sleep 3
done

echo ""
echo "=== Create topic orders (RF=3, min.insync.replicas=2) ==="
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --create --if-not-exists \
  --topic orders \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2

echo ""
echo "=== Topic describe ==="
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --describe --topic orders

echo ""
echo "=== ACL: producer-app WRITE + DESCRIBE on orders ==="
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --add --allow-principal User:producer-app \
  --operation Write --operation Describe \
  --topic orders

echo ""
echo "=== ACL: analyst READ + DESCRIBE on orders ==="
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --add --allow-principal User:analyst \
  --operation Read --operation Describe \
  --topic orders

echo ""
echo "=== ACL: analyst READ on consumer groups ==="
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --add --allow-principal User:analyst \
  --operation Read \
  --group "*"

echo ""
echo "=== ACL: producer-app IDEMPOTENT_WRITE (cluster) ==="
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" \
  --add --allow-principal User:producer-app \
  --operation IdempotentWrite \
  --cluster

echo ""
echo "=== List ACLs ==="
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CFG" --list

echo ""
echo "Setup done."
