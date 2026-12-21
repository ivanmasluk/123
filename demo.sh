#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
export ES_DB=es_demo.db

echo "=== 0. Reset & init schema ==="
rm -f es_demo.db
python -c "from init_db import init; init(reset=False)"

echo ""
echo "=== 1. Create order (Event Sourcing + Outbox in one transaction) ==="
python - <<'PY'
from order_service import append_event, get_conn, rebuild_order
import json

conn = get_conn()
order_id = "order-demo-1"
eid = append_event(conn, order_id, "order_created", {
    "items": [{"sku": "BOOK-1", "qty": 2}],
    "amount": 1500
})
conn.commit()
conn.close()
print(f"Created {order_id}, event_id={eid}")
print("State from events (rebuild):")
print(json.dumps(rebuild_order(order_id), indent=2, ensure_ascii=False))
PY

echo ""
echo "=== 2. Outbox proof: event is durable before any publish ==="
python - <<'PY'
import sqlite3, os
conn = sqlite3.connect(os.environ["ES_DB"])
cur = conn.cursor()
print("outbox (sent should be 0):")
for row in cur.execute("SELECT event_id, type, sent FROM outbox"):
    print(" ", row)
print("event_bus count:", cur.execute("SELECT COUNT(*) FROM event_bus").fetchone()[0])
conn.close()
print("→ Even if process dies here, event is safe in outbox.")
PY

echo ""
echo "=== 3. Run Outbox Relay once ==="
python - <<'PY'
from relay import publish_outbox
n = publish_outbox()
print(f"Published {n} event(s)")
import sqlite3, os
conn = sqlite3.connect(os.environ["ES_DB"])
print("outbox after relay:")
for row in conn.execute("SELECT event_id, type, sent FROM outbox"):
    print(" ", row)
print("event_bus:")
for row in conn.execute("SELECT event_id, type FROM event_bus"):
    print(" ", row)
conn.close()
PY

echo ""
echo "=== 4. Saga choreography (process bus → emit next events → relay) ==="
python - <<'PY'
from saga_handlers import process_bus
from relay import publish_outbox
import time

for step in range(6):
    process_bus()
    publish_outbox()
    time.sleep(0.1)

from order_service import rebuild_order
import json
print("Final ES state:")
print(json.dumps(rebuild_order("order-demo-1"), indent=2, ensure_ascii=False))

import sqlite3, os
conn = sqlite3.connect(os.environ["ES_DB"])
print("\nFull event history:")
for v, t, p in conn.execute("SELECT version, type, payload FROM events WHERE order_id='order-demo-1' ORDER BY version"):
    print(f"  v{v}: {t}  {p}")
conn.close()
PY

echo ""
echo "=== 5. Projection (CQRS read model) ==="
python - <<'PY'
from projection_service import poll_once
poll_once()
import sqlite3, os
conn = sqlite3.connect(os.environ["ES_DB"])
conn.row_factory = sqlite3.Row
row = conn.execute("SELECT * FROM orders_view WHERE order_id='order-demo-1'").fetchone()
print("orders_view:", dict(row) if row else None)
conn.close()
PY

echo ""
echo "=== 6. Idempotency: run projection again (must SKIP) ==="
python - <<'PY'
from projection_service import poll_once
print("Second poll:")
poll_once()
PY

echo ""
echo "=== Done. All core guarantees demonstrated. ==="
