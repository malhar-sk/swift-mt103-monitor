"""The lakehouse's transformation logic as plain PySpark functions.

pipeline.py wires these into a Databricks Lakeflow Declarative Pipeline; the tests run them
on a local SparkSession. Keeping them here means the logic that runs on Databricks is the
logic that was tested.

Validation is written with native Spark functions (no Python UDF), so it runs inside the
JVM at full speed. test_transforms.py checks it gives exactly the same reasons as the
reference implementation in mt103.py, message for message.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

import mt103

# Explicit schema: Auto Loader never has to infer it, so new files are read without a
# schema-sampling pass and a bad file can never change the table's columns.
EVENT_SCHEMA = StructType([
    StructField("event", StringType()),
    StructField("tx_id", StringType()),
    StructField("raw", StringType()),
    StructField("injected_fault", StringType()),
    StructField("ts", StringType()),
])

EVENT_KINDS = ["sent", "dropped_at_source", "acked", "sla_breach", "duplicate"]
TS_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX"  # swift.TimeLayout and sample_events.TIME_FORMAT

# Java-regex twin of mt103.MESSAGE_RE (groups: sender, receiver, date, currency, amount).
MESSAGE_PATTERN = (
    r"^\{1:F01([^}]*)\}"
    r"\{2:I103([^}]*?)X?\}"
    r"\{4::32A:([^A-Z]{6})([A-Z]{3})([^}]*?)-?\}$"
)
BIC_PATTERN = mt103.BIC_RE.pattern

# Data-quality rules on the event envelope (silver_events). Rows breaking them are dropped
# by the pipeline and counted in its event log; measure.py reconciles against that.
EVENT_EXPECTATIONS = {
    "known_event_kind": "event IN ('" + "', '".join(EVENT_KINDS) + "')",
    "has_tx_id": "tx_id IS NOT NULL AND tx_id <> ''",
    "has_event_time": "event_time IS NOT NULL",
}


def with_event_time(df: DataFrame) -> DataFrame:
    """Add event_time (timestamp) parsed from the ts text; unparseable times become null."""
    return df.withColumn("event_time", F.try_to_timestamp(F.col("ts"), F.lit(TS_PATTERN)))


def dedupe_events(df: DataFrame, streaming: bool = False) -> DataFrame:
    """Drop repeated events (for example a file uploaded twice).

    An event is identified by kind, transaction and time. In streaming mode a 10 minute
    watermark bounds the state Spark keeps, so memory stays flat however long it runs.
    """
    keys = ["event", "tx_id", "event_time"]
    if streaming:
        return df.withWatermark("event_time", "10 minutes").dropDuplicatesWithinWatermark(keys)
    return df.dropDuplicates(keys)


def _trimmed(raw: Column) -> Column:
    return F.regexp_replace(F.coalesce(raw, F.lit("")), r"^\s+|\s+$", "")


def parse_payments(df: DataFrame) -> DataFrame:
    """Parse the raw MT103 of every 'sent' event and add a `reasons` array (empty = valid)."""
    text = _trimmed(F.col("raw"))
    part = lambda i: F.regexp_extract(text, MESSAGE_PATTERN, i)  # noqa: E731
    matched = text.rlike(MESSAGE_PATTERN)
    df = (
        df.filter(F.col("event") == "sent")
        .withColumn("_ok", matched)
        .withColumn("sender_bic", F.when(F.col("_ok"), part(1)))
        .withColumn("receiver_bic", F.when(F.col("_ok"), part(2)))
        .withColumn("date_text", F.when(F.col("_ok"), part(3)))
        .withColumn("currency", F.when(F.col("_ok"), part(4)))
        .withColumn("_amount_text", F.when(F.col("_ok"), F.regexp_replace(part(5), ",", ".")))
        .withColumn("value_date", F.expr("to_date(try_to_timestamp(date_text, 'yyMMdd'))"))
        .withColumn("amount", F.expr("try_cast(_amount_text AS DECIMAL(38, 4))"))
    )
    checks = [
        (mt103.BAD_SENDER_BIC, ~F.col("sender_bic").rlike(BIC_PATTERN)),
        (mt103.BAD_RECEIVER_BIC, ~F.col("receiver_bic").rlike(BIC_PATTERN)),
        (mt103.BAD_CURRENCY, ~F.col("currency").isin(sorted(mt103.ISO_4217))),
        (mt103.NON_POSITIVE_AMOUNT, F.col("amount").isNull() | (F.col("amount") <= 0)),
        (mt103.BAD_DATE, F.col("value_date").isNull()),
    ]
    reasons = F.when(~F.col("_ok"), F.array(F.lit(mt103.UNPARSEABLE))).otherwise(
        F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, cond in checks]))
    )
    return df.withColumn("reasons", reasons).drop("_ok", "_amount_text")


PAYMENT_COLUMNS = ["tx_id", "event_time", "sender_bic", "receiver_bic", "value_date", "currency", "amount"]


def valid_payments(parsed: DataFrame) -> DataFrame:
    """Payments that passed every check: the silver table."""
    return parsed.filter(F.size("reasons") == 0).select(*PAYMENT_COLUMNS, "source_file")


def quarantined_payments(parsed: DataFrame) -> DataFrame:
    """Payments that failed at least one check, kept with the raw text and every reason."""
    return parsed.filter(F.size("reasons") > 0).select(
        "tx_id", "event_time", "raw", "reasons", "injected_fault", "source_file")


# ---------------------------------------------------------------- gold

def sla_per_minute(events: DataFrame) -> DataFrame:
    """Per minute: messages sent, acked, breached and duplicated, and the breach rate."""
    count_of = lambda kind: F.sum(F.when(F.col("event") == kind, 1).otherwise(0))  # noqa: E731
    return (
        events.groupBy(F.date_trunc("minute", "event_time").alias("minute"))
        .agg(count_of("sent").alias("sent"), count_of("acked").alias("acked"),
             count_of("sla_breach").alias("sla_breaches"), count_of("duplicate").alias("duplicates"),
             count_of("dropped_at_source").alias("dropped_at_source"))
        .withColumn("breach_rate", F.when(F.col("sent") > 0, F.col("sla_breaches") / F.col("sent")))
        .orderBy("minute")
    )


def ack_latency(events: DataFrame) -> DataFrame:
    """One row per acknowledged message: how long the ack took, in milliseconds.

    Transaction IDs can repeat, so each ack is paired with the latest send before it.
    """
    sent = events.filter(F.col("event") == "sent").select("tx_id", F.col("event_time").alias("sent_at"))
    acked = events.filter(F.col("event") == "acked").select("tx_id", F.col("event_time").alias("acked_at"))
    pairs = sent.join(acked, "tx_id").filter(F.col("acked_at") >= F.col("sent_at"))
    pairs = pairs.groupBy("tx_id", "acked_at").agg(F.max("sent_at").alias("sent_at"))
    return pairs.withColumn(
        "latency_ms",
        (F.unix_micros("acked_at") - F.unix_micros("sent_at")) / F.lit(1000.0),
    )


def ack_latency_per_minute(events: DataFrame) -> DataFrame:
    """Per minute: acked count and p50 / p95 / max ack latency in milliseconds."""
    return (
        ack_latency(events).groupBy(F.date_trunc("minute", "sent_at").alias("minute"))
        .agg(F.count("*").alias("acked"),
             F.percentile_approx("latency_ms", 0.5, 10000).alias("p50_ms"),
             F.percentile_approx("latency_ms", 0.95, 10000).alias("p95_ms"),
             F.max("latency_ms").alias("max_ms"))
        .orderBy("minute")
    )


def corridor_volume(payments: DataFrame) -> DataFrame:
    """Valid payment count and value per sender -> receiver corridor and currency."""
    return (
        payments.groupBy("sender_bic", "receiver_bic", "currency")
        .agg(F.count("*").alias("payments"), F.sum("amount").alias("total_amount"),
             F.avg("amount").cast("decimal(38,2)").alias("avg_amount"))
        .orderBy(F.desc("payments"))
    )


def quality_scorecard(parsed: DataFrame) -> DataFrame:
    """How well the checks did against the injected answer key, per fault kind.

    For each injected fault: how many were injected and how many the matching check caught.
    The row with fault 'none' counts valid messages, and `caught` there means wrongly
    quarantined (false positives).
    """
    mapping = F.create_map(*[x for k, v in mt103.REASON_FOR_FAULT.items() for x in (F.lit(k), F.lit(v))])
    fault = F.when(F.coalesce(F.col("injected_fault"), F.lit("")) == "", F.lit("none")).otherwise(
        F.col("injected_fault"))
    caught = F.when(F.col("fault") == "none", F.size("reasons") > 0).otherwise(
        F.coalesce(F.expr("array_contains(reasons, expected_reason)"), F.lit(False)))
    return (
        parsed.withColumn("fault", fault)
        .withColumn("expected_reason", F.try_element_at(mapping, F.col("fault")))
        .select(F.col("fault").alias("injected_fault"), caught.alias("caught"))
        .groupBy("injected_fault")
        .agg(F.count("*").alias("messages"), F.sum(F.col("caught").cast("int")).alias("caught"))
        .withColumn("catch_rate", F.col("caught") / F.col("messages"))
        .orderBy("injected_fault")
    )
