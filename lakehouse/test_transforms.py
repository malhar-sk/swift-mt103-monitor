"""Run the pipeline's PySpark logic on a local SparkSession.

The key test checks that the Spark validation gives exactly the same reasons as the
reference validator in mt103.py for every message, so what runs on Databricks matches what
the unit tests and measure.py prove.
"""

import os
import sys
from decimal import Decimal

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import mt103  # noqa: E402
import transforms as T  # noqa: E402
from sample_events import Config, generate  # noqa: E402
from test_mt103 import FAULTS, VALID  # noqa: E402

EDGE_CASES = [
    VALID, *FAULTS.values(), "", "   ", "hello", "{1:F01DEUTDEDB}", VALID.replace("{4:", "{3:"),
    "{1:F01BANK1}{2:I103X}{4::32A:991399ZZZ0.00-}",
    "{1:F01DEUTDEDB}{2:I103CHASUS33XXXX}{4::32A:261210USD12.50-}",
    *[VALID.replace("DEUTDEDB", b) for b in ["DEUTDEDBFRA", "DEUTDEDBF", "deutdedb", "1EUTDEDB"]],
    *[VALID.replace("12.50", a) for a in ["12,50", "0.01", "0.00", "0", "-1", "abc", ""]],
    *[VALID.replace("261210", d) for d in ["240229", "250229", "261231", "261301", "260100"]],
    *[VALID.replace("USD", c) for c in ["EUR", "INR", "XXX", "ZZZ"]],
    "  " + VALID + "\n",
]


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (SparkSession.builder.master("local[2]").appName("lakehouse-tests")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.ansi.enabled", "true")  # Databricks serverless runs with ANSI on
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def events_df(spark, events):
    rows = [{k: e.get(k) for k in ("event", "tx_id", "raw", "injected_fault", "ts")} for e in events]
    df = spark.createDataFrame(rows, schema=T.EVENT_SCHEMA)
    return T.with_event_time(df).withColumn("source_file", F.lit("f"))


def sent(raw, fault="", tx="TXN1"):
    return {"event": "sent", "tx_id": tx, "raw": raw, "injected_fault": fault, "ts": "2026-12-10T09:00:00.000000Z"}


def test_spark_validation_matches_reference_on_edge_cases(spark):
    events = [sent(r, tx=f"TXN{i}") for i, r in enumerate(EDGE_CASES)]
    got = {r.tx_id: list(r.reasons) for r in T.parse_payments(events_df(spark, events)).collect()}
    for i, raw in enumerate(EDGE_CASES):
        assert got[f"TXN{i}"] == mt103.validate(raw)[1], raw


def test_spark_validation_matches_reference_on_generated_traffic(spark):
    events = [e for e in generate(Config(minutes=20, bad_rate=0.3, seed=21)) if e["event"] == "sent"]
    for i, e in enumerate(events):
        e["tx_id"] = f"T{i}"  # unique, to compare row by row
    got = {r.tx_id: list(r.reasons) for r in T.parse_payments(events_df(spark, events)).collect()}
    assert len(got) == len(events)
    mismatches = [e["raw"] for e in events if got[e["tx_id"]] != mt103.validate(e["raw"])[1]]
    assert mismatches == []


def test_parsed_fields(spark):
    row = T.parse_payments(events_df(spark, [sent(VALID)])).first()
    assert (row.sender_bic, row.receiver_bic, row.currency) == ("DEUTDEDB", "CHASUS33", "USD")
    assert str(row.value_date) == "2026-12-10"
    assert row.amount == Decimal("12.5000")
    assert row.event_time is not None


def test_bad_timestamps_become_null_not_errors(spark):
    df = events_df(spark, [{"event": "sent", "tx_id": "X", "raw": VALID, "ts": "yesterday"}])
    assert df.first().event_time is None


def test_valid_and_quarantine_split_reconciles(spark):
    events = [e for e in generate(Config(minutes=10, bad_rate=0.2, seed=8)) if e["event"] == "sent"]
    parsed = T.parse_payments(events_df(spark, events)).cache()
    valid, quarantined = T.valid_payments(parsed), T.quarantined_payments(parsed)
    assert valid.count() + quarantined.count() == len(events)
    assert quarantined.filter("size(reasons) = 0").count() == 0
    assert set(valid.columns) == {*T.PAYMENT_COLUMNS, "source_file"}


def test_dedupe_drops_replayed_events(spark):
    events = generate(Config(minutes=2, seed=3))
    df = events_df(spark, events + events[:50])
    assert T.dedupe_events(df).count() == len(events)


def test_envelope_expectations_compile_and_pass_good_events(spark):
    df = events_df(spark, generate(Config(minutes=1, seed=3)))
    for name, rule in T.EVENT_EXPECTATIONS.items():
        assert df.filter(f"NOT ({rule})").count() == 0, name


def test_gold_tables(spark):
    events = generate(Config(minutes=5, bad_rate=0.2, slow_rate=0.05, seed=6))
    df = T.dedupe_events(events_df(spark, events)).cache()

    sla = T.sla_per_minute(df).collect()
    assert sum(r.sent for r in sla) == sum(e["event"] == "sent" for e in events)
    assert sum(r.sla_breaches for r in sla) == sum(e["event"] == "sla_breach" for e in events)

    lat = T.ack_latency_per_minute(df).collect()
    assert sum(r.acked for r in lat) == sum(e["event"] == "acked" for e in events)
    assert all(1000 <= r.p50_ms <= r.p95_ms <= r.max_ms <= 2100 for r in lat)

    parsed = T.parse_payments(df)
    corridors = T.corridor_volume(T.valid_payments(parsed)).collect()
    assert sum(r.payments for r in corridors) == T.valid_payments(parsed).count()

    score = {r.injected_fault: r for r in T.quality_scorecard(parsed).collect()}
    assert score["none"].caught == 0
    for fault in mt103.REASON_FOR_FAULT:
        assert score[fault].catch_rate == 1.0
