"""CDC consumer: initial snapshot + incremental change apply.

Pattern:
  1. Snapshot: copy current source state into the ODS and record the LSN the
     snapshot is consistent with (batch path for the initial load).
  2. Incremental: read changes with lsn > offset, in order, validate and map
     each to the canonical model, apply idempotently, then advance the offset.
  3. Bad records go to a dead-letter table; the stream keeps moving.
"""
import json
from . import ods
from .source import TABLES, PKS

STATUS_CUSTOMER = {"A": "ACTIVE", "I": "INACTIVE"}
STATUS_ORDER = {"O": "OPEN", "S": "SHIPPED", "C": "CANCELLED"}


def _row_values(table, raw):
    """Validate and map a source row (dict) to canonical values."""
    if table == "src_customer":
        email = (raw.get("email") or "").strip().lower()
        if "@" not in email:
            raise ValueError(f"invalid email: {raw.get('email')!r}")
        if raw["status"] not in STATUS_CUSTOMER:
            raise ValueError(f"unknown customer status: {raw['status']!r}")
        return {"name": raw["name"].strip(), "email": email, "status": STATUS_CUSTOMER[raw["status"]]}
    if table == "src_sales_order":
        if raw["status"] not in STATUS_ORDER:
            raise ValueError(f"unknown order status: {raw['status']!r}")
        if raw["total"] is None or raw["total"] < 0:
            raise ValueError(f"negative total: {raw['total']!r}")
        return {"customer_id": raw["customer_id"], "status": STATUS_ORDER[raw["status"]],
                "total": round(float(raw["total"]), 2), "currency": raw["currency"].upper()}
    if table == "src_order_line":
        if raw["qty"] is None or raw["qty"] <= 0:
            raise ValueError(f"qty must be positive: {raw['qty']!r}")
        return {"order_id": raw["order_id"], "sku": raw["sku"], "qty": raw["qty"],
                "unit_price": round(float(raw["unit_price"]), 2)}
    raise ValueError(f"unknown table {table}")


def max_lsn(src):
    return src.execute("SELECT COALESCE(MAX(lsn),0) FROM cdc_change_log").fetchone()[0]


def snapshot(src, ods_conn):
    """Initial load: copy all current rows, then start CDC from the snapshot LSN."""
    snap_lsn = max_lsn(src)
    stats = {"snapshot_lsn": snap_lsn, "rows": 0, "dead_lettered": 0}
    for table in TABLES:
        for row in src.execute(f"SELECT * FROM {table}"):
            raw = dict(row)
            pk = raw[PKS[table]]
            try:
                ods.upsert(ods_conn, table, pk, _row_values(table, raw), snap_lsn)
                stats["rows"] += 1
            except ValueError as e:
                ods.dead_letter(ods_conn, snap_lsn, table, pk, str(e), json.dumps(raw))
                stats["dead_lettered"] += 1
    ods.set_offset(ods_conn, snap_lsn)
    ods_conn.commit()
    return stats


def run_sync(src, ods_conn, batch=500):
    """Apply all pending changes. Safe to call repeatedly or after a replay."""
    offset = ods.get_offset(ods_conn)
    changes = src.execute(
        "SELECT * FROM cdc_change_log WHERE lsn > ? ORDER BY lsn LIMIT ?", (offset, batch)).fetchall()
    stats = {"read": len(changes), "applied": 0, "dead_lettered": 0, "from_lsn": offset, "to_lsn": offset}
    for ch in changes:
        table, op, pk, lsn = ch["table_name"], ch["op"], ch["pk"], ch["lsn"]
        try:
            if op == "D":
                ods.soft_delete(ods_conn, table, pk, lsn)
            else:
                ods.upsert(ods_conn, table, pk, _row_values(table, json.loads(ch["after_json"])), lsn)
            stats["applied"] += 1
        except ValueError as e:
            ods.dead_letter(ods_conn, lsn, table, pk, str(e), ch["after_json"] or ch["before_json"])
            stats["dead_lettered"] += 1
        ods.set_offset(ods_conn, lsn)
        stats["to_lsn"] = lsn
    ods_conn.commit()
    return stats


def lag(src, ods_conn):
    return max_lsn(src) - ods.get_offset(ods_conn)


def reconcile(src, ods_conn):
    """Compare source and ODS (counts and value checksums) per table."""
    checks = {
        "src_customer": ("SELECT COUNT(*), 0 FROM src_customer",
                         "SELECT COUNT(*), 0 FROM ods_customer WHERE is_deleted=0"),
        "src_sales_order": ("SELECT COUNT(*), ROUND(COALESCE(SUM(total),0),2) FROM src_sales_order",
                            "SELECT COUNT(*), ROUND(COALESCE(SUM(total),0),2) FROM ods_order WHERE is_deleted=0"),
        "src_order_line": ("SELECT COUNT(*), ROUND(COALESCE(SUM(qty*unit_price),0),2) FROM src_order_line",
                           "SELECT COUNT(*), ROUND(COALESCE(SUM(qty*unit_price),0),2) FROM ods_order_line WHERE is_deleted=0"),
    }
    out = []
    for table, (qs, qo) in checks.items():
        s = tuple(src.execute(qs).fetchone())
        o = tuple(ods_conn.execute(qo).fetchone())
        dlq = ods_conn.execute("SELECT COUNT(*) FROM ods_dead_letter WHERE table_name=?", (table,)).fetchone()[0]
        out.append({"table": table, "source_count": s[0], "ods_count": o[0],
                    "source_value": s[1], "ods_value": o[1],
                    "match": s == o, "dead_letters": dlq})
    return out
