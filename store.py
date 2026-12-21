"""External system stub: SQLite with unique event_id (idempotent upsert)."""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

DEFAULT_DB = Path(__file__).resolve().parents[1] / "data" / "orders_result.db"


class OrderStore:
    def __init__(self, db_path: str | Path | None = None, work_ms: int = 50):
        self.db_path = Path(db_path or DEFAULT_DB)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.work_ms = work_ms
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_orders (
                    event_id   TEXT PRIMARY KEY,
                    order_id   TEXT NOT NULL,
                    payload    TEXT NOT NULL,
                    partition  INTEGER,
                    offset     INTEGER,
                    processed_at REAL NOT NULL
                )
                """
            )
            conn.commit()
            conn.close()

    def process(self, event_id: str, order_id: str, payload: str, partition: int, offset: int) -> str:
        """Simulate slow external write. Returns 'inserted' | 'duplicate'."""
        time.sleep(self.work_ms / 1000.0)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    """
                    INSERT INTO processed_orders (event_id, order_id, payload, partition, offset, processed_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (event_id, order_id, payload, partition, offset, time.time()),
                )
                conn.commit()
                return "inserted"
            except sqlite3.IntegrityError:
                conn.rollback()
                return "duplicate"
            finally:
                conn.close()

    def stats(self) -> dict[str, Any]:
        conn = self._connect()
        total = conn.execute("SELECT COUNT(*) FROM processed_orders").fetchone()[0]
        unique_orders = conn.execute("SELECT COUNT(DISTINCT order_id) FROM processed_orders").fetchone()[0]
        conn.close()
        return {"rows": total, "unique_orders": unique_orders, "db": str(self.db_path)}

    def reset(self) -> None:
        with self._lock:
            if self.db_path.exists():
                self.db_path.unlink()
            self._init_db()
