"""SQLite storage for booked orders and open incidents."""
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path


class Store:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._open()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS erp_orders (order_id TEXT PRIMARY KEY, content TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS incidents (
                    id INTEGER PRIMARY KEY, position TEXT UNIQUE NOT NULL, key TEXT, payload BLOB, headers TEXT,
                    diagnosis TEXT, status TEXT NOT NULL DEFAULT 'open', decision TEXT, created_at REAL, decided_at REAL);
            """)

    def _open(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        return db

    # ---- the demo ERP's order table ----
    def book_order(self, order: dict) -> None:
        content = json.dumps(order, sort_keys=True)
        with closing(self._open()) as db:
            try:
                db.execute("INSERT INTO erp_orders VALUES (?,?)", (order["order_id"], content))
            except sqlite3.IntegrityError:
                booked = db.execute("SELECT content FROM erp_orders WHERE order_id=?", (order["order_id"],)).fetchone()
                if booked["content"] != content:
                    raise ValueError(f"Duplicate key: order {order['order_id']} already exists with other content") from None
                # Same order delivered twice: already booked, so there is nothing to do.

    def booked(self) -> list[str]:
        with closing(self._open()) as db:
            return [r["order_id"] for r in db.execute("SELECT order_id FROM erp_orders ORDER BY order_id")]

    # ---- incidents ----
    def known(self, position: str) -> bool:
        with closing(self._open()) as db:
            return db.execute("SELECT 1 FROM incidents WHERE position=?", (position,)).fetchone() is not None

    def add_incident(self, position: str, key: str, payload: bytes, headers: dict, diagnosis: dict) -> None:
        with closing(self._open()) as db:
            db.execute("INSERT OR IGNORE INTO incidents (position,key,payload,headers,diagnosis,created_at) VALUES (?,?,?,?,?,?)",
                       (position, key, payload, json.dumps(headers), json.dumps(diagnosis), time.time()))

    def incidents(self) -> list[dict]:
        with closing(self._open()) as db:
            return [self._row(r) for r in db.execute("SELECT * FROM incidents ORDER BY id")]

    def incident(self, number: int) -> dict | None:
        with closing(self._open()) as db:
            row = db.execute("SELECT * FROM incidents WHERE id=?", (number,)).fetchone()
            return self._row(row) if row else None

    def move(self, number: int, old: str, new: str, decision: dict | None = None) -> bool:
        """Change the status only if it is still `old`, so two clicks can never both win."""
        with closing(self._open()) as db:
            return db.execute("UPDATE incidents SET status=?, decision=?, decided_at=? WHERE id=? AND status=?",
                              (new, json.dumps(decision), time.time(), number, old)).rowcount == 1

    @staticmethod
    def _row(r: sqlite3.Row) -> dict:
        return {**dict(r), "headers": json.loads(r["headers"]), "diagnosis": json.loads(r["diagnosis"]),
                "decision": json.loads(r["decision"]) if r["decision"] else None}
