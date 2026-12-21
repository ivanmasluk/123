import sqlite3
import json
import uuid
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import os

DB = os.environ.get("ES_DB", "es_demo.db")
app = FastAPI(title="Order Service (Event Sourcing)")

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

def rebuild_order(order_id: str) -> Optional[Dict[str, Any]]:
    conn = get_conn()
    rows = conn.execute(
        "SELECT type, payload, version FROM events WHERE order_id = ? ORDER BY version",
        (order_id,)
    ).fetchall()
    conn.close()

    if not rows:
        return None

    state = {
        "order_id": order_id,
        "status": "new",
        "amount": 0,
        "items": [],
        "payment_id": None,
        "reservation_id": None,
        "version": 0,
    }

    for r in rows:
        payload = json.loads(r["payload"])
        t = r["type"]
        state["version"] = r["version"]

        if t == "order_created":
            state["status"] = "created"
            state["amount"] = payload.get("amount", 0)
            state["items"] = payload.get("items", [])
        elif t == "order_paid":
            state["status"] = "paid"
            state["payment_id"] = payload.get("payment_id")
        elif t == "inventory_reserved":
            state["status"] = "reserved"
            state["reservation_id"] = payload.get("reservation_id")
        elif t == "order_shipped":
            state["status"] = "shipped"
        elif t == "order_cancelled":
            state["status"] = "cancelled"
        elif t == "payment_refunded":
            state["status"] = "refunded"
            state["payment_id"] = None
        elif t == "inventory_released":
            state["reservation_id"] = None
            if state["status"] == "reserved":
                state["status"] = "paid"
        elif t == "order_failed":
            state["status"] = "failed"

    return state

class CreateOrderRequest(BaseModel):
    items: List[Dict[str, Any]]
    amount: int

@app.post("/orders")
def create_order(req: CreateOrderRequest):
    order_id = f"order-{uuid.uuid4().hex[:8]}"
    conn = get_conn()
    try:
        event_id = append_event(conn, order_id, "order_created", {
            "items": req.items,
            "amount": req.amount
        })
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise HTTPException(500, str(e))
    finally:
        conn.close()

    return {"order_id": order_id, "event_id": event_id, "status": "created"}

@app.get("/orders/{order_id}")
def get_order(order_id: str):
    state = rebuild_order(order_id)
    if not state:
        raise HTTPException(404, "Order not found")
    return state

@app.get("/orders/{order_id}/events")
def get_events(order_id: str):
    conn = get_conn()
    rows = conn.execute(
        "SELECT event_id, type, payload, version, created_at FROM events WHERE order_id = ? ORDER BY version",
        (order_id,)
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]

@app.post("/orders/{order_id}/pay")
def pay_order(order_id: str):
    state = rebuild_order(order_id)
    if not state:
        raise HTTPException(404, "Order not found")
    if state["status"] != "created":
        raise HTTPException(400, f"Cannot pay from status={state['status']}")

    payment_id = f"pay-{uuid.uuid4().hex[:6]}"
    conn = get_conn()
    try:
        event_id = append_event(conn, order_id, "order_paid", {"payment_id": payment_id})
        conn.commit()
    finally:
        conn.close()
    return {"event_id": event_id, "payment_id": payment_id}

@app.post("/orders/{order_id}/cancel")
def cancel_order(order_id: str):
    state = rebuild_order(order_id)
    if not state:
        raise HTTPException(404, "Order not found")
    if state["status"] in ("shipped", "cancelled", "failed"):
        raise HTTPException(400, f"Cannot cancel from status={state['status']}")

    conn = get_conn()
    try:
        event_id = append_event(conn, order_id, "order_cancelled", {})
        conn.commit()
    finally:
        conn.close()
    return {"event_id": event_id}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
