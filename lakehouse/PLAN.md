# Payments lakehouse: build plan

Goal: land pimon's simulated MT103 stream in a Databricks lakehouse (bronze → silver → gold) with
data-quality checks whose accuracy is measured against deliberately injected bad messages.
Branch: `lakehouse`. One part per day. Each run first checks what broke since the last part
(CI on this branch, local tests) and fixes it before starting the next part. Keep each part small.

| Part | What | Status |
|---|---|---|
| 1 | Go: JSON-lines event writer (`PIMON_EVENTS_DIR`), labelled bad-message injection (`PIMON_BAD_RATE`), Go tests | done 2026-12-10 |
| 2 | Python: `lakehouse/mt103.py` parses an MT103 string (BICs, 32A date/currency/amount) and validates it, returning a list of reasons; pytest; CI job for pytest | done 2026-12-10 (37 tests) |
| 3 | Python: `lakehouse/sample_events.py` writes offline event files in the same shape as the Go writer (so nothing needs Kafka or the Pi); `lakehouse/upload.py` pushes finished `events-*.jsonl` files to a Unity Catalog Volume via the Databricks Files API, with `--dry-run`; host and token from env only | done 2026-12-10 |
| 4 | Databricks pipeline (Lakeflow Declarative Pipelines, Python): bronze (Auto Loader over the Volume), silver (parsed, de-duplicated, expectations) and a quarantine table with the reason; transform logic unit-tested locally | done 2026-12-10 |
| 5 | Gold tables: per-minute SLA breach rate, ack latency p50/p95, volume per sender→receiver corridor; `lakehouse/dashboard.sql` | done 2026-12-10 |
| 6 | `lakehouse/measure.py`: injected-bad caught, valid wrongly quarantined, bronze = silver + quarantine reconciliation; README section with honest results (blank until run on Databricks) | done 2026-12-10 |

## Needs the owner
- All six parts are built, tested offline, and ran live on Databricks Free Edition on 2026-12-10 (results in lakehouse/README.md). Rerunning needs `DATABRICKS_HOST` /
  `DATABRICKS_TOKEN` set locally (or ~/.databrickscfg). See lakehouse/README.md, "Run it on Databricks".
- Merging `lakehouse` into `main` waits for the owner's approval.

## Event file format (part 1)
One JSON object per line, in `events-<UTC start>.jsonl` (finished) or `current.jsonl.part` (still being written):

| Field | Meaning |
|---|---|
| `event` | `sent`, `dropped_at_source`, `acked`, `sla_breach` or `duplicate` |
| `tx_id` | transaction ID (random, so it can repeat over a long run) |
| `raw` | MT103 text; `sent` and `dropped_at_source` only |
| `injected_fault` | `bad_bic`, `bad_currency`, `non_positive_amount` or `bad_date`; empty means a valid message. The answer key: it never travels over Kafka |
| `ts` | UTC time, RFC 3339 with nanoseconds |
