-- ODS on Aurora PostgreSQL: design sketch (NOT run by the demo).
-- The demo uses SQLite as a stand-in; the table shapes, keys and upsert pattern carry over.

CREATE SCHEMA IF NOT EXISTS ods;

-- Current-state tables: one row per business key.
-- src_lsn = change number (Aurora/Postgres: bigint) that produced the row; an older change never overwrites a newer one.
CREATE TABLE IF NOT EXISTS ods.customer (
    customer_id  bigint PRIMARY KEY,
    name         text        NOT NULL,
    email        text        NOT NULL,
    status       text        NOT NULL CHECK (status IN ('ACTIVE','INACTIVE')),
    is_deleted   boolean     NOT NULL DEFAULT false,
    src_lsn      bigint      NOT NULL,
    loaded_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ods.sales_order (
    order_id     bigint PRIMARY KEY,
    customer_id  bigint        NOT NULL,
    status       text          NOT NULL CHECK (status IN ('OPEN','SHIPPED','CANCELLED')),
    total        numeric(12,2) NOT NULL CHECK (total >= 0),
    currency     char(3)       NOT NULL,
    is_deleted   boolean       NOT NULL DEFAULT false,
    src_lsn      bigint        NOT NULL,
    loaded_at    timestamptz   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_order_customer ON ods.sales_order (customer_id) WHERE NOT is_deleted;
CREATE INDEX IF NOT EXISTS ix_order_status   ON ods.sales_order (status)      WHERE NOT is_deleted;

CREATE TABLE IF NOT EXISTS ods.order_line (
    line_id      bigint PRIMARY KEY,
    order_id     bigint        NOT NULL,
    sku          text          NOT NULL,
    qty          integer       NOT NULL CHECK (qty > 0),
    unit_price   numeric(12,2) NOT NULL,
    is_deleted   boolean       NOT NULL DEFAULT false,
    src_lsn      bigint        NOT NULL,
    loaded_at    timestamptz   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_line_order ON ods.order_line (order_id) WHERE NOT is_deleted;

-- Consumer offset: one row per consumer (ODS, analytics feed, ...). Saved only after the change is applied.
CREATE TABLE IF NOT EXISTS ods.sync_state (
    consumer  text PRIMARY KEY,
    last_lsn  bigint NOT NULL
);

-- Dead letters: failed changes parked with reason and payload; replay does not duplicate them.
CREATE TABLE IF NOT EXISTS ods.dead_letter (
    lsn         bigint      NOT NULL,
    table_name  text        NOT NULL,
    pk          text        NOT NULL,
    reason      text        NOT NULL,
    payload     jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    PRIMARY KEY (lsn, table_name, pk)
);

-- Idempotent upsert: same rule as the demo (apply only if the incoming change is not older).
INSERT INTO ods.sales_order (order_id, customer_id, status, total, currency, src_lsn)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (order_id) DO UPDATE
   SET customer_id = EXCLUDED.customer_id,
       status      = EXCLUDED.status,
       total       = EXCLUDED.total,
       currency    = EXCLUDED.currency,
       is_deleted  = false,
       src_lsn     = EXCLUDED.src_lsn,
       loaded_at   = now()
 WHERE EXCLUDED.src_lsn >= ods.sales_order.src_lsn;

-- Soft delete (never moves the row backwards in time).
UPDATE ods.sales_order
   SET is_deleted = true, src_lsn = $2, loaded_at = now()
 WHERE order_id = $1 AND src_lsn <= $2;

-- Park a bad change once, even if replayed.
INSERT INTO ods.dead_letter (lsn, table_name, pk, reason, payload)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (lsn, table_name, pk) DO NOTHING;

-- Reconciliation view: compare with the same query run on the source.
CREATE OR REPLACE VIEW ods.reconcile_orders AS
SELECT count(*) AS order_count, round(coalesce(sum(total),0), 2) AS order_total
  FROM ods.sales_order WHERE NOT is_deleted;

-- Scale notes (validate with a load test, do not assume):
--  * Batch upserts (hundreds to thousands per transaction); keep transactions short.
--  * Partition very large tables (e.g. by order date); partial indexes keep deleted rows out of hot paths.
--  * Egress reads go to an Aurora read replica so they never compete with ingestion.
--  * Check plans with EXPLAIN (ANALYZE, BUFFERS) on the real queries.
