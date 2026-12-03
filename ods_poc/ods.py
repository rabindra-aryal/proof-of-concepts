"""Operational data store (ODS): canonical, current-state model.

Design points:
- One row per business key holding the *current* state (not history).
- `src_lsn` records the source change that produced the row; an older change
  can never overwrite a newer one (idempotent, safe to replay).
- Deletes are soft (`is_deleted`) so consumers and audits can see them.
- `ods_sync_state` stores the consumer offset (last applied LSN).
- `ods_dead_letter` holds changes that fail validation, without blocking the stream.
"""
import sqlite3

DDL = """
CREATE TABLE IF NOT EXISTS ods_customer (
    customer_id INTEGER PRIMARY KEY, name TEXT, email TEXT, status TEXT,
    is_deleted INTEGER DEFAULT 0, src_lsn INTEGER, loaded_at TEXT);
CREATE TABLE IF NOT EXISTS ods_order (
    order_id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT, total REAL, currency TEXT,
    is_deleted INTEGER DEFAULT 0, src_lsn INTEGER, loaded_at TEXT);
CREATE TABLE IF NOT EXISTS ods_order_line (
    line_id INTEGER PRIMARY KEY, order_id INTEGER, sku TEXT, qty INTEGER, unit_price REAL,
    is_deleted INTEGER DEFAULT 0, src_lsn INTEGER, loaded_at TEXT);
CREATE TABLE IF NOT EXISTS ods_sync_state (consumer TEXT PRIMARY KEY, last_lsn INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ods_dead_letter (
    id INTEGER PRIMARY KEY AUTOINCREMENT, lsn INTEGER, table_name TEXT, pk TEXT,
    reason TEXT, payload TEXT, ts TEXT DEFAULT (datetime('now')));
"""

# source table -> (ods table, pk column, data columns)
MAP = {
    "src_customer": ("ods_customer", "customer_id", ["name", "email", "status"]),
    "src_sales_order": ("ods_order", "order_id", ["customer_id", "status", "total", "currency"]),
    "src_order_line": ("ods_order_line", "line_id", ["order_id", "sku", "qty", "unit_price"]),
}


def connect(path):
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_ods(conn):
    conn.executescript(DDL)
    conn.commit()


def upsert(conn, src_table, pk, values, lsn):
    """Insert or update current state. Applies only if lsn >= stored lsn."""
    ods_table, pk_col, cols = MAP[src_table]
    names = [pk_col] + cols + ["is_deleted", "src_lsn", "loaded_at"]
    marks = ",".join("?" for _ in cols) + ",0,?,datetime('now')"
    sets = ",".join(f"{c}=excluded.{c}" for c in cols + ["is_deleted", "src_lsn", "loaded_at"])
    conn.execute(
        f"INSERT INTO {ods_table} ({','.join(names)}) VALUES (?,{marks}) "
        f"ON CONFLICT({pk_col}) DO UPDATE SET {sets} WHERE excluded.src_lsn >= {ods_table}.src_lsn",
        [pk] + [values[c] for c in cols] + [lsn])


def soft_delete(conn, src_table, pk, lsn):
    ods_table, pk_col, _ = MAP[src_table]
    conn.execute(
        f"UPDATE {ods_table} SET is_deleted=1, src_lsn=?, loaded_at=datetime('now') "
        f"WHERE {pk_col}=? AND src_lsn<=?", (lsn, pk, lsn))


def get_offset(conn, consumer="ods"):
    row = conn.execute("SELECT last_lsn FROM ods_sync_state WHERE consumer=?", (consumer,)).fetchone()
    return row[0] if row else 0


def set_offset(conn, lsn, consumer="ods"):
    conn.execute("INSERT INTO ods_sync_state(consumer,last_lsn) VALUES(?,?) "
                 "ON CONFLICT(consumer) DO UPDATE SET last_lsn=excluded.last_lsn", (consumer, lsn))


def dead_letter(conn, lsn, table, pk, reason, payload):
    """Park a failed change. Keyed by (lsn, table, pk), so a replay does not add duplicates."""
    exists = conn.execute(
        "SELECT 1 FROM ods_dead_letter WHERE lsn=? AND table_name=? AND pk=?",
        (lsn, table, str(pk))).fetchone()
    if exists:
        return
    conn.execute("INSERT INTO ods_dead_letter(lsn,table_name,pk,reason,payload) VALUES (?,?,?,?,?)",
                 (lsn, table, str(pk), reason, payload))