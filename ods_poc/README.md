# ODS + CDC proof of concept

A small, runnable demonstration of the pattern: **source ERP -> change data capture -> operational data store (ODS) -> API egress**.

## Run it (about 2 minutes)

```
python -m venv .venv
.venv\Scripts\activate          (Windows)   or   source .venv/bin/activate   (Mac/Linux)
pip install -r requirements.txt
python -m pytest -q             # 6 tests should pass
uvicorn ods_poc.api:app --port 8000
```
Open http://localhost:8000 (the demo page) and http://localhost:8000/docs (API docs).
Needs Python 3.9+; the databases are local SQLite files created in `./data`.

## Five-minute demo script
1. **Reset**, then **1. Initial snapshot**. Reconciliation shows source and ODS match. This is the batch path: a consistent copy taken at a known LSN (log sequence number).
2. Click **New order**, **Ship order**, **Messy email update**, **Delete a line**. The change log fills; the lag counter goes up. The ODS has not changed yet.
3. **3. Run CDC sync**. Changes apply in order. Point out: `usd` became `USD`, `O/S/C` became `OPEN/SHIPPED/CANCELLED`, the messy email was trimmed and lowercased, the deleted line is struck through (soft delete).
4. **Bad record** then **Run CDC sync**. The invalid customer goes to the dead-letter table and the stream keeps moving. Reconciliation explains the difference.
5. **Replay all changes**. The consumer offset is rewound to 0 and every change re-applied. Nothing changes: processing is idempotent (each row remembers the LSN that produced it, and older changes cannot overwrite newer ones).
6. **Fetch** an order through the API: the egress layer assembles order + customer + lines from the canonical model.

## How it maps to production
| This POC | Production equivalent |
|---|---|
| Triggers write to `cdc_change_log` with an LSN | Log-based CDC (for example Debezium reading the database transaction log) publishing to Kafka |
| `run_sync` reads changes after the stored offset | Kafka consumer with committed offsets |
| `ods_sync_state` | Consumer group offsets |
| `ods_dead_letter` | Dead-letter topic or queue plus alerting |
| SQLite ODS | Relational database (for example Postgres or SQL Server) or a lakehouse table |
| `/api/*` | API gateway with versioned contracts, auth, rate limits |

## Design decisions
- **Current-state store.** One row per business key; history stays in the source and the change log.
- **Idempotent apply.** `src_lsn` guards every row, so replays and redeliveries are safe.
- **Soft deletes.** Consumers and auditors can see that a record was removed.
- **Canonical model.** Source codes and formats are mapped once, at the boundary.
- **Reconciliation.** Counts and value totals are compared per table; differences are explained by pending lag or dead letters.
- **Snapshot + CDC.** Initial load records its LSN, and CDC continues from there.

## Honest limits
- Trigger-based capture in SQLite stands in for log-based CDC; there is no Kafka or Debezium here.
- No schema evolution, authentication, multi-source merge, or performance testing.
- Data is sample retail-order data, not Infor structures.

## Files
- `ods_poc/source.py` source system and change capture
- `ods_poc/cdc.py` snapshot, incremental apply, validation, reconciliation
- `ods_poc/ods.py` ODS schema, idempotent upsert, offsets, dead letters
- `ods_poc/api.py` REST egress and demo controls; `ods_poc/ui.html` demo page
- `tests/test_cdc.py` six tests
