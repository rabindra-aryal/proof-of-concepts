"""Egress layer (REST API over the ODS) and the demo web UI.

Run:  uvicorn ods_poc.api:app --port 8001      then open http://localhost:8001
"""
import os
from pathlib import Path
from typing import Optional
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

from . import source, ods, cdc, scenarios

DATA_DIR = Path(os.environ.get("ODS_POC_DATA", Path(__file__).resolve().parent / "data"))
SRC_PATH, ODS_PATH = DATA_DIR / "source.db", DATA_DIR / "ods.db"

app = FastAPI(title="ODS + CDC proof of concept", version="1.0.0",
              description="Source ERP -> change data capture -> operational data store -> API egress")


def _conns():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    src, tgt = source.connect(str(SRC_PATH)), ods.connect(str(ODS_PATH))
    source.init_source(src)
    ods.init_ods(tgt)
    return src, tgt


def _rows(conn, sql, args=()):
    return [dict(r) for r in conn.execute(sql, args).fetchall()]


@app.get("/api/health")
def health():
    src, tgt = _conns()
    return {"status": "ok", "source_max_lsn": cdc.max_lsn(src),
            "ods_offset": ods.get_offset(tgt), "lag_changes": cdc.lag(src, tgt)}


@app.get("/api/reconcile")
def reconcile():
    src, tgt = _conns()
    return cdc.reconcile(src, tgt)


@app.get("/api/customers/{customer_id}")
def get_customer(customer_id: int):
    _, tgt = _conns()
    rows = _rows(tgt, "SELECT * FROM ods_customer WHERE customer_id=? AND is_deleted=0", (customer_id,))
    if not rows:
        raise HTTPException(404, {"code": "NOT_FOUND", "message": f"customer {customer_id} not found"})
    return rows[0]


@app.get("/api/orders")
def list_orders(status: Optional[str] = None, customer_id: Optional[int] = None, limit: int = 50, offset: int = 0):
    _, tgt = _conns()
    sql, args = "SELECT * FROM ods_order WHERE is_deleted=0", []
    if status:
        sql += " AND status=?"
        args.append(status.upper())
    if customer_id:
        sql += " AND customer_id=?"
        args.append(customer_id)
    sql += " ORDER BY order_id LIMIT ? OFFSET ?"
    return _rows(tgt, sql, args + [limit, offset])


@app.get("/api/orders/{order_id}")
def get_order(order_id: int):
    """Canonical order with customer and lines, assembled from the ODS."""
    _, tgt = _conns()
    orders = _rows(tgt, "SELECT * FROM ods_order WHERE order_id=? AND is_deleted=0", (order_id,))
    if not orders:
        raise HTTPException(404, {"code": "NOT_FOUND", "message": f"order {order_id} not found"})
    order = orders[0]
    order["customer"] = (_rows(tgt, "SELECT customer_id,name,email,status FROM ods_customer WHERE customer_id=?",
                               (order["customer_id"],)) or [None])[0]
    order["lines"] = _rows(tgt, "SELECT line_id,sku,qty,unit_price FROM ods_order_line "
                                "WHERE order_id=? AND is_deleted=0 ORDER BY line_id", (order_id,))
    return order


# ---------------- demo controls ----------------

@app.post("/api/demo/reset")
def demo_reset():
    for p in (SRC_PATH, ODS_PATH):
        if p.exists():
            p.unlink()
    src, tgt = _conns()
    return {"message": "Reset. Source seeded; ODS empty. Run the initial snapshot.", "max_lsn": cdc.max_lsn(src)}


@app.post("/api/demo/snapshot")
def demo_snapshot():
    src, tgt = _conns()
    return cdc.snapshot(src, tgt)


@app.post("/api/demo/change/{name}")
def demo_change(name: str):
    if name not in scenarios.SCENARIOS:
        raise HTTPException(404, f"unknown scenario {name}")
    src, _ = _conns()
    return {"message": scenarios.SCENARIOS[name](src)}


@app.post("/api/demo/sync")
def demo_sync():
    src, tgt = _conns()
    return cdc.run_sync(src, tgt)


@app.post("/api/demo/replay")
def demo_replay(from_lsn: int = 0):
    """Rewind the consumer offset and re-apply: proves idempotency."""
    src, tgt = _conns()
    ods.set_offset(tgt, from_lsn)
    tgt.commit()
    return cdc.run_sync(src, tgt)


@app.get("/api/demo/state")
def demo_state():
    src, tgt = _conns()
    return {
        "lag": cdc.lag(src, tgt), "source_max_lsn": cdc.max_lsn(src), "ods_offset": ods.get_offset(tgt),
        "source": {"orders": _rows(src, "SELECT order_id,customer_id,status,total,currency FROM src_sales_order ORDER BY 1"),
                   "customers": _rows(src, "SELECT customer_id,name,email,status FROM src_customer ORDER BY 1"),
                   "lines": _rows(src, "SELECT line_id,order_id,sku,qty,unit_price FROM src_order_line ORDER BY 1")},
        "changelog": _rows(src, "SELECT lsn,table_name,op,pk,ts FROM cdc_change_log ORDER BY lsn DESC LIMIT 12"),
        "ods": {"orders": _rows(tgt, "SELECT order_id,customer_id,status,total,currency,is_deleted,src_lsn FROM ods_order ORDER BY 1"),
                "customers": _rows(tgt, "SELECT customer_id,name,email,status,is_deleted,src_lsn FROM ods_customer ORDER BY 1"),
                "lines": _rows(tgt, "SELECT line_id,order_id,sku,qty,unit_price,is_deleted,src_lsn FROM ods_order_line ORDER BY 1")},
        "reconcile": cdc.reconcile(src, tgt),
        "dead_letters": _rows(tgt, "SELECT lsn,table_name,pk,reason FROM ods_dead_letter ORDER BY id DESC LIMIT 8"),
    }


@app.get("/", response_class=HTMLResponse)
def index():
    return (Path(__file__).parent / "ui.html").read_text()
