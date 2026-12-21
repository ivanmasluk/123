#!/usr/bin/env bash
# Reproduce: kill consumer mid-batch, restart, verify no loss / no duplicates
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export PYTHONPATH=src

echo "=== 0. Reset store ==="
python -c "from store import OrderStore; OrderStore().reset(); print(OrderStore().stats())"

echo ""
echo "=== 1. Produce 200 events ==="
python src/produce_orders.py --count 200 --orders 40

echo ""
echo "=== 2. Start 2 consumers in background ==="
python src/consumer.py --id a --workers 2 --queue-size 16 --work-ms 80 > /tmp/cons-a.log 2>&1 &
PID_A=$!
python src/consumer.py --id b --workers 2 --queue-size 16 --work-ms 80 > /tmp/cons-b.log 2>&1 &
PID_B=$!
echo "PIDs: $PID_A $PID_B"
sleep 3

echo ""
echo "=== 3. Partial progress (wait a bit) ==="
sleep 5
python src/stats.py

echo ""
echo "=== 4. Kill -9 consumer A mid-work ==="
kill -9 $PID_A || true
echo "killed $PID_A"
sleep 2
python src/stats.py

echo ""
echo "=== 5. Restart consumer A ==="
python src/consumer.py --id a --workers 2 --queue-size 16 --work-ms 80 > /tmp/cons-a2.log 2>&1 &
PID_A2=$!
echo "restarted as $PID_A2"

echo ""
echo "=== 6. Wait until processed ~= 200 ==="
for i in $(seq 1 40); do
  STAT=$(python src/stats.py)
  echo "  t=${i}s $STAT"
  ROWS=$(python -c "from store import OrderStore; print(OrderStore().stats()['rows'])")
  if [ "$ROWS" -ge 200 ]; then
    break
  fi
  sleep 2
done

echo ""
echo "=== 7. Stop consumers gracefully ==="
kill -TERM $PID_B $PID_A2 2>/dev/null || true
sleep 3
kill -9 $PID_B $PID_A2 2>/dev/null || true

echo ""
echo "=== 8. Final stats ==="
python src/stats.py
echo "Expected: rows=200, duplicates only if redelivered & idempotent path hit"
echo "Logs: /tmp/cons-a.log /tmp/cons-b.log /tmp/cons-a2.log"
