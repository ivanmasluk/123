import sqlite3
import os

DB = os.environ.get("ES_DB", "es_demo.db")

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS events (
        event_id   TEXT PRIMARY KEY,
        order_id   TEXT NOT NULL,
        type       TEXT NOT NULL,
        payload    TEXT NOT NULL,
        version    INTEGER NOT NULL,
        created_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS outbox (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id   TEXT NOT NULL UNIQUE,
        order_id   TEXT NOT NULL,
        type       TEXT NOT NULL,
        payload    TEXT NOT NULL,
        created_at TEXT NOT NULL,
        sent       INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS event_bus (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id   TEXT NOT NULL UNIQUE,
        order_id   TEXT NOT NULL,
        type       TEXT NOT NULL,
        payload    TEXT NOT NULL,
        published_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS orders_view (
        order_id     TEXT PRIMARY KEY,
        status       TEXT NOT NULL,
        amount       INTEGER NOT NULL DEFAULT 0,
        payment_id   TEXT,
        reservation_id TEXT,
        version      INTEGER NOT NULL DEFAULT 0,
        updated_at   TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS processed_events (
        event_id   TEXT PRIMARY KEY,
        processed_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS saga_processed (
        event_id   TEXT PRIMARY KEY,
        processed_at TEXT NOT NULL
    )""",
]

def init(reset=True):
    if reset and os.path.exists(DB):
        try:
            os.remove(DB)
        except OSError:
            pass
    conn = sqlite3.connect(DB, timeout=10)
    c = conn.cursor()
    for stmt in SCHEMA:
        c.execute(stmt)
    conn.commit()
    conn.close()
    print(f"DB initialized: {DB}")

if __name__ == "__main__":
    init(reset=True)
