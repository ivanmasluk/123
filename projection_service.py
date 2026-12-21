import sqlite3
import json
import time
from datetime import datetime, timezone
import os

DB = os.environ.get("ES_DB", "es_demo.db")

def get_conn():
    conn = sqlite3.connect(DB, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn

def now():
    return datetime.now(timezone.utc).isoformat()

def already_processed(conn, event_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)
    ).fetchone()
    return row is not None

def mark_processed(conn, event_id: str):
    conn.execute(
        "INSERT OR IGNORE INTO processed_events (event_id, processed_at) VALUES (?, ?)",
        (event_id, now())
    )

def apply_to_view(conn, event_id: str, order_id: str, event_type: str, payload: dict):
    if already_processed(conn, event_id):
        print(f"[projection] SKIP (idempotent) {event_id} {event_type}")
        return

    row = conn.execute(
        "SELECT * FROM orders_view WHERE order_id = ?", (order_id,)
    ).fetchone()

    status = row["status"] if row else "new"
    amount = row["amount"] if row else 0
    payment_id = row["payment_id"] if row else None
    reservation_id = row["reservation_id"] if row else None
    version = row["version"] if row else 0

    if event_type == "order_created":
        status = "created"
        amount = payload.get("amount", 0)
    elif event_type == "order_paid":
        status = "paid"
        payment_id = payload.get("payment_id")
    elif event_type == "inventory_reserved":
        status = "reserved"
        reservation_id = payload.get("reservation_id")
    elif event_type == "order_shipped":
        status = "shipped"
    elif event_type == "order_cancelled":
        status = "cancelled"
    elif event_type == "payment_refunded":
        status = "refunded"
        payment_id = None
    elif event_type == "inventory_released":
        reservation_id = None
        if status == "reserved":
            status = "paid"
    elif event_type == "order_failed":
        status = "failed"

    version += 1
    ts = now()

    conn.execute("""
        INSERT INTO orders_view (order_id, status, amount, payment_id, reservation_id, version, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(order_id) DO UPDATE SET
            status=excluded.status,
            amount=excluded.amount,
            payment_id=excluded.payment_id,
            reservation_id=excluded.reservation_id,
            version=excluded.version,
            updated_at=excluded.updated_at
    """, (order_id, status, amount, payment_id, reservation_id, version, ts))

    mark_processed(conn, event_id)
    print(f"[projection] APPLIED {event_id} {event_type} → status={status}")

def poll_once():
    conn = get_conn()
    rows = conn.execute(
        "SELECT event_id, order_id, type, payload FROM event_bus ORDER BY id"
    ).fetchall()

    for r in rows:
        payload = json.loads(r["payload"])
        apply_to_view(conn, r["event_id"], r["order_id"], r["type"], payload)

    conn.commit()
    conn.close()

def run_loop(interval=1.0):
    print("[projection] started, polling event_bus...")
    while True:
        try:
            poll_once()
        except Exception as e:
            print(f"[projection] error: {e}")
        time.sleep(interval)

if __name__ == "__main__":
    run_loop()
