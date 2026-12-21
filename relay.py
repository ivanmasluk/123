import sqlite3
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

def publish_outbox(batch_size=50):
    conn = get_conn()
    rows = conn.execute(
        "SELECT id, event_id, order_id, type, payload FROM outbox WHERE sent = 0 ORDER BY id LIMIT ?",
        (batch_size,)
    ).fetchall()

    published = 0
    for r in rows:
        try:
            conn.execute(
                "INSERT OR IGNORE INTO event_bus (event_id, order_id, type, payload, published_at) VALUES (?,?,?,?,?)",
                (r["event_id"], r["order_id"], r["type"], r["payload"], now())
            )
            conn.execute("UPDATE outbox SET sent = 1 WHERE id = ?", (r["id"],))
            published += 1
            print(f"[relay] published {r['event_id']} {r['type']}")
        except Exception as e:
            print(f"[relay] failed {r['event_id']}: {e}")
            conn.rollback()
            continue

    conn.commit()
    conn.close()
    return published

def run_loop(interval=0.5):
    print("[relay] started, polling outbox...")
    while True:
        try:
            n = publish_outbox()
            if n == 0:
                time.sleep(interval)
        except Exception as e:
            print(f"[relay] error: {e}")
            time.sleep(interval)

if __name__ == "__main__":
    run_loop()
