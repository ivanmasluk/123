import sqlite3
import json
import uuid
import time
from datetime import datetime, timezone
import os
import random

DB = os.environ.get("ES_DB", "es_demo.db")

def get_conn():
    conn = sqlite3.connect(DB, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn

def now():
    return datetime.now(timezone.utc).isoformat()

def next_version(conn, order_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(version), 0) AS v FROM events WHERE order_id = ?",
        (order_id,)
    ).fetchone()
    return row["v"] + 1

def append_event(conn, order_id: str, event_type: str, payload: dict) -> str:
    event_id = str(uuid.uuid4())
    version = next_version(conn, order_id)
    payload_json = json.dumps(payload, ensure_ascii=False)
    ts = now()
    conn.execute(
        "INSERT INTO events (event_id, order_id, type, payload, version, created_at) VALUES (?,?,?,?,?,?)",
        (event_id, order_id, event_type, payload_json, version, ts)
    )
    conn.execute(
        "INSERT INTO outbox (event_id, order_id, type, payload, created_at, sent) VALUES (?,?,?,?,?,0)",
        (event_id, order_id, event_type, payload_json, ts)
    )
    return event_id

def already_processed(conn, event_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM saga_processed WHERE event_id = ?", (event_id,)
    ).fetchone()
    return row is not None

def mark_processed(conn, event_id: str):
    conn.execute(
        "INSERT OR IGNORE INTO saga_processed (event_id, processed_at) VALUES (?, ?)",
        (event_id, now())
    )

FAIL_PAYMENT = os.environ.get("FAIL_PAYMENT", "0") == "1"
FAIL_INVENTORY = os.environ.get("FAIL_INVENTORY", "0") == "1"
FAIL_DELIVERY = os.environ.get("FAIL_DELIVERY", "0") == "1"

def handle_order_created(conn, order_id: str, payload: dict):
    print(f"[saga:payment] order_created → trying payment for {order_id}")
    if FAIL_PAYMENT:
        print(f"[saga:payment] FAIL → order_cancelled")
        append_event(conn, order_id, "order_cancelled", {"reason": "payment_failed"})
        return

    payment_id = f"pay-{uuid.uuid4().hex[:6]}"
    append_event(conn, order_id, "order_paid", {"payment_id": payment_id})
    print(f"[saga:payment] SUCCESS payment_id={payment_id}")

def handle_order_paid(conn, order_id: str, payload: dict):
    print(f"[saga:inventory] order_paid → reserving stock for {order_id}")
    if FAIL_INVENTORY:
        print(f"[saga:inventory] FAIL → payment_refunded + order_failed")
        append_event(conn, order_id, "payment_refunded", {"payment_id": payload.get("payment_id")})
        append_event(conn, order_id, "order_failed", {"reason": "inventory_unavailable"})
        return

    reservation_id = f"res-{uuid.uuid4().hex[:6]}"
    append_event(conn, order_id, "inventory_reserved", {"reservation_id": reservation_id})
    print(f"[saga:inventory] SUCCESS reservation_id={reservation_id}")

def handle_inventory_reserved(conn, order_id: str, payload: dict):
    print(f"[saga:delivery] inventory_reserved → shipping {order_id}")
    if FAIL_DELIVERY:
        print(f"[saga:delivery] FAIL → inventory_released + payment_refunded + order_failed")
        append_event(conn, order_id, "inventory_released", {"reservation_id": payload.get("reservation_id")})
        append_event(conn, order_id, "payment_refunded", {})
        append_event(conn, order_id, "order_failed", {"reason": "delivery_failed"})
        return

    append_event(conn, order_id, "order_shipped", {})
    print(f"[saga:delivery] SUCCESS order_shipped")

HANDLERS = {
    "order_created": handle_order_created,
    "order_paid": handle_order_paid,
    "inventory_reserved": handle_inventory_reserved,
}

def process_bus():
    conn = get_conn()
    rows = conn.execute(
        "SELECT event_id, order_id, type, payload FROM event_bus ORDER BY id"
    ).fetchall()

    for r in rows:
        event_id = r["event_id"]
        if already_processed(conn, event_id):
            continue

        event_type = r["type"]
        payload = json.loads(r["payload"])

        handler = HANDLERS.get(event_type)
        if handler:
            handler(conn, r["order_id"], payload)

        mark_processed(conn, event_id)
        conn.commit()

    conn.close()

def run_loop(interval=0.7):
    print("[saga] choreography handlers started...")
    while True:
        try:
            process_bus()
        except Exception as e:
            print(f"[saga] error: {e}")
        time.sleep(interval)

if __name__ == "__main__":
    run_loop()
