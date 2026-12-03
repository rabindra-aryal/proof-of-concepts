"""Change scenarios run against the source system to demonstrate CDC."""


def _next(conn, table, col):
    return conn.execute(f"SELECT COALESCE(MAX({col}),0)+1 FROM {table}").fetchone()[0]


def new_order(src):
    oid, lid = _next(src, "src_sales_order", "order_id"), _next(src, "src_order_line", "line_id")
    src.execute("INSERT INTO src_sales_order VALUES (?,?,?,?,?,datetime('now'))", (oid, 2, "O", 275.0, "usd"))
    src.execute("INSERT INTO src_order_line VALUES (?,?,?,?,?)", (lid, oid, "RUN-GHOST-10", 1, 125.0))
    src.execute("INSERT INTO src_order_line VALUES (?,?,?,?,?)", (lid + 1, oid, "RUN-TRAIL-08", 1, 150.0))
    src.commit()
    return f"Inserted order {oid} with 2 lines (currency 'usd' will be normalized to USD)"


def ship_order(src):
    row = src.execute("SELECT order_id FROM src_sales_order WHERE status='O' ORDER BY order_id LIMIT 1").fetchone()
    if not row:
        return "No open order to ship"
    src.execute("UPDATE src_sales_order SET status='S', updated_at=datetime('now') WHERE order_id=?", (row[0],))
    src.commit()
    return f"Order {row[0]} status O -> S (SHIPPED)"


def cancel_order(src):
    row = src.execute("SELECT order_id FROM src_sales_order WHERE status='O' ORDER BY order_id DESC LIMIT 1").fetchone()
    if not row:
        return "No open order to cancel"
    src.execute("UPDATE src_sales_order SET status='C', updated_at=datetime('now') WHERE order_id=?", (row[0],))
    src.commit()
    return f"Order {row[0]} status -> C (CANCELLED)"


def update_email(src):
    src.execute("UPDATE src_customer SET email='  Buyer@Summit.EXAMPLE ', updated_at=datetime('now') WHERE customer_id=1")
    src.commit()
    return "Customer 1 email changed with messy casing/spaces (ODS stores it trimmed, lowercase)"


def delete_line(src):
    row = src.execute("SELECT line_id FROM src_order_line ORDER BY line_id DESC LIMIT 1").fetchone()
    if not row:
        return "No line to delete"
    src.execute("DELETE FROM src_order_line WHERE line_id=?", (row[0],))
    src.commit()
    return f"Deleted order line {row[0]} (ODS soft-deletes it)"


def bad_customer(src):
    cid = _next(src, "src_customer", "customer_id")
    src.execute("INSERT INTO src_customer VALUES (?,?,?,?,datetime('now'))", (cid, "Broken Data Inc", "not-an-email", "A"))
    src.commit()
    return f"Inserted customer {cid} with an invalid email (goes to the dead-letter table, stream continues)"


SCENARIOS = {
    "new_order": new_order,
    "ship_order": ship_order,
    "cancel_order": cancel_order,
    "update_email": update_email,
    "delete_line": delete_line,
    "bad_customer": bad_customer,
}
