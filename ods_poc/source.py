"""Source system: a small ERP-like database (stands in for Infor/any ERP).

Change capture is done with database triggers that write every insert,
update and delete into `cdc_change_log` with a monotonically increasing LSN
(log sequence number). In production this role is played by log-based CDC
(for example Debezium reading the database transaction log and publishing to
Kafka). The consumer side of this POC does not care which one produced the
changes: it only needs ordered change events with before/after images.
"""
import sqlite3

TABLES = {
    "src_customer": ["customer_id", "name", "email", "status", "updated_at"],
    "src_sales_order": ["order_id", "customer_id", "status", "total", "currency", "updated_at"],
    "src_order_line": ["line_id", "order_id", "sku", "qty", "unit_price"],
}
PKS = {"src_customer": "customer_id", "src_sales_order": "order_id", "src_order_line": "line_id"}

DDL = """
CREATE TABLE IF NOT EXISTS src_customer (
    customer_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT,
    status TEXT NOT NULL,              -- A = active, I = inactive
    updated_at TEXT
);
CREATE TABLE IF NOT EXISTS src_sales_order (
    order_id INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES src_customer(customer_id),
    status TEXT NOT NULL,              -- O = open, S = shipped, C = cancelled
    total REAL NOT NULL,
    currency TEXT NOT NULL,
    updated_at TEXT
);
CREATE TABLE IF NOT EXISTS src_order_line (
    line_id INTEGER PRIMARY KEY,
    order_id INTEGER NOT NULL REFERENCES src_sales_order(order_id),
    sku TEXT NOT NULL,
    qty INTEGER NOT NULL,
    unit_price REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS cdc_change_log (
    lsn INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL,
    op TEXT NOT NULL,                  -- I, U, D
    pk TEXT NOT NULL,
    before_json TEXT,
    after_json TEXT,
    ts TEXT DEFAULT (datetime('now'))
);
"""


def _json_obj(prefix, cols):
    return "json_object(" + ",".join(f"'{c}',{prefix}.{c}" for c in cols) + ")"


def _create_triggers(conn):
    for table, cols in TABLES.items():
        pk = PKS[table]
        short = table.replace("src_", "")
        conn.execute(f"""CREATE TRIGGER IF NOT EXISTS trg_{short}_ins AFTER INSERT ON {table} BEGIN
            INSERT INTO cdc_change_log(table_name, op, pk, before_json, after_json)
            VALUES('{table}','I',NEW.{pk},NULL,{_json_obj('NEW', cols)}); END;""")
        conn.execute(f"""CREATE TRIGGER IF NOT EXISTS trg_{short}_upd AFTER UPDATE ON {table} BEGIN
            INSERT INTO cdc_change_log(table_name, op, pk, before_json, after_json)
            VALUES('{table}','U',NEW.{pk},{_json_obj('OLD', cols)},{_json_obj('NEW', cols)}); END;""")
        conn.execute(f"""CREATE TRIGGER IF NOT EXISTS trg_{short}_del AFTER DELETE ON {table} BEGIN
            INSERT INTO cdc_change_log(table_name, op, pk, before_json, after_json)
            VALUES('{table}','D',OLD.{pk},{_json_obj('OLD', cols)},NULL); END;""")


def connect(path):
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_source(conn):
    """Create tables, load seed data (before triggers exist, so history is not
    in the change log), then enable change capture."""
    conn.executescript(DDL)
    if conn.execute("SELECT COUNT(*) FROM src_customer").fetchone()[0] == 0:
        conn.executemany(
            "INSERT INTO src_customer VALUES (?,?,?,?,datetime('now'))",
            [(1, "Summit Outfitters", "buyer@summit.example", "A"),
             (2, "Cascade Running Co", "ap@cascade.example", "A"),
             (3, "Harbor Footwear", "orders@harbor.example", "I")])
        conn.executemany(
            "INSERT INTO src_sales_order VALUES (?,?,?,?,?,datetime('now'))",
            [(1001, 1, "O", 360.0, "USD"), (1002, 1, "S", 150.0, "USD"),
             (1003, 2, "O", 540.0, "USD"), (1004, 2, "C", 90.0, "USD")])
        conn.executemany(
            "INSERT INTO src_order_line VALUES (?,?,?,?,?)",
            [(1, 1001, "RUN-GHOST-10", 2, 120.0), (2, 1001, "RUN-LACE-01", 6, 20.0),
             (3, 1002, "RUN-GHOST-10", 1, 150.0), (4, 1003, "RUN-TRAIL-08", 4, 135.0),
             (5, 1004, "RUN-SOCK-02", 6, 15.0)])
        conn.commit()
    _create_triggers(conn)
    conn.commit()
