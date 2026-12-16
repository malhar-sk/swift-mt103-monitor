# Payments lakehouse

pimon's simulated SWIFT MT103 traffic, landed in a Databricks lakehouse with data-quality checks
whose accuracy is measured against deliberately broken messages.

> **Simulation only.** Every message is synthetic (see the main README). The point is the pipeline
> and the way it is tested, not the data.

```mermaid
flowchart LR
  P[pimon, Go<br/>PIMON_EVENTS_DIR<br/>PIMON_BAD_RATE] -- events-*.jsonl --> U[upload.py]
  S[sample_events.py<br/>offline twin of pimon] -- events-*.jsonl --> U
  U -- Files API --> V[(Unity Catalog Volume)]
  V -- Auto Loader --> B[bronze_events]
  B --> SE[silver_events<br/>time parsed, envelope checks,<br/>duplicates removed]
  SE --> PC[payments_checked<br/>fields + reasons]
  PC --> SP[silver_payments]
  PC --> Q[quarantine_payments]
  SE --> G1[gold_sla_per_minute]
  SE --> G2[gold_ack_latency]
  SP --> G3[gold_corridor_volume]
  PC --> G4[gold_quality_scorecard]
```

## How the checks are measured

pimon can break a share of messages on purpose (`PIMON_BAD_RATE`): a malformed sender BIC, a currency
that is not ISO 4217, a negative amount, or an impossible date. It records which fault it injected
in the event file, but the fault never travels over Kafka, so the checks cannot read the answer.
`gold_quality_scorecard` and `measure.py` then compare what the checks flagged with what was injected,
and count valid messages that were wrongly quarantined.

Three things keep the numbers trustworthy:

- **One set of rules, tested twice.** `mt103.py` is the reference validator. `transforms.py` implements
  the same rules in native Spark functions (no Python UDF, so it runs at JVM speed), and
  `test_transforms.py` checks the two agree message for message on edge cases and on generated traffic.
- **Nothing disappears.** Every sent payment lands in exactly one of `silver_payments` or
  `quarantine_payments`, with every reason it failed; `dashboard.sql` query 5 checks the difference is 0.
- **Replays are harmless.** Files are uploaded with `overwrite=false` and moved aside once sent, and
  `silver_events` drops repeated events, so a file sent twice is counted once.

## Results so far (offline, 60 minutes of generated traffic, `--bad-rate 0.1 --seed 7`)

| | |
|---|---|
| Events | 13,285 (6,085 sent, 1,115 dropped before sending, 6,010 acked, 59 SLA breaches, 16 duplicates) |
| Reconciliation | 6,085 sent = 5,463 valid + 622 quarantined |
| Injected faults caught | 622 of 622 (each by its own check) |
| Valid payments wrongly quarantined | 0 of 5,463 |
| SLA breach rate | 0.97% |
| Ack latency | p50 1,512 ms, p95 1,969 ms |

Read the catch rate for what it is: the injected faults are the four defects the checks were written
for, so 100% shows the checks and the plumbing work end to end, not that they would catch unknown
defects.

## Live run on Databricks (Free Edition, serverless, 2026-12-10)

The same hour of traffic, uploaded with `upload.py` (61 files) and processed by the pipeline:

| | |
|---|---|
| First run | completed in about 75 s, every table built, 0 rows dropped by any expectation |
| `bronze_events` → `silver_events` | 13,285 → 13,285 (all three envelope checks passed on every row) |
| Reconciliation | 6,085 sent = 5,463 `silver_payments` + 622 `quarantine_payments` |
| `gold_quality_scorecard` | 150/150 bad BIC, 157/157 bad currency, 166/166 bad date, 149/149 non-positive amount; 0 of 5,463 valid wrongly quarantined |
| `gold_sla_per_minute` | 59 breaches of 6,085 sent (0.97%) |
| `gold_ack_latency` | median p50 1,511 ms, worst minute p95 1,997 ms |
| Replay test | one already-processed file uploaded again under a new name: `bronze_events` grew by its 220 rows, `silver_events` and every table after it stayed exactly the same (incremental run: 62 s) |

The live numbers match the offline `measure.py` run, which is the point: the Spark rules and the
reference validator agree. The pipeline was created through the REST API with the settings in
`databricks.yml`; deploying with `databricks bundle deploy` itself has not been tried yet.

Reproduce: `python sample_events.py --out events --minutes 60 --bad-rate 0.1 --seed 7` then
`python measure.py --dir events`.

## Files

| File | What it does |
|---|---|
| `mt103.py` | Reference parser and validator for the simulated MT103 messages |
| `sample_events.py` | Writes event files in pimon's format without Kafka or a Pi (deterministic with `--seed`) |
| `upload.py` | Sends finished event files to a Volume; retries with backoff, never sends a file twice |
| `transforms.py` | All pipeline logic as plain PySpark functions |
| `pipeline.py` | Lakeflow Declarative Pipeline wiring the tables above |
| `databricks.yml` | Asset Bundle that deploys the pipeline (serverless) |
| `setup.sql` | Creates the schema and landing Volume |
| `dashboard.sql` | Health, corridors, quality scorecard, quarantine reasons, reconciliation |
| `measure.py` | The same measurements offline, from event files |

`sample_events.py`, `upload.py` and `measure.py` use only the Python standard library.

## Tests

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest -q
```

The Spark tests need Java 17 and run with ANSI mode on, like Databricks serverless. CI runs everything
on every push.

## Run it on Databricks

Needs a Databricks workspace (Free Edition works) and the Databricks CLI.

1. Run `setup.sql` in the SQL editor.
2. Create a personal access token, then set `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and
   `LAKEHOUSE_VOLUME=/Volumes/workspace/payments/landing/events` in your shell (never in a file in the repo).
3. Produce events: run pimon with `PIMON_EVENTS_DIR=events PIMON_BAD_RATE=0.1`, or
   `python sample_events.py --out events`.
4. `python upload.py --dir events` (or `--watch 30` next to a running pimon).
5. From this folder: `databricks bundle deploy`, then `databricks bundle run payments_lakehouse`.
6. Open `dashboard.sql` queries in the SQL editor.

The pipeline is triggered (`continuous: false`) to stay within Free Edition limits; switch to
continuous for lower latency on a paid workspace.
