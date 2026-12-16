"""Databricks Lakeflow Declarative Pipeline: bronze -> silver -> gold for pimon's events.

Tables (all in the pipeline's target catalog and schema):

  bronze_events            every line of every uploaded file, untouched, plus where it came from
  silver_events            parsed time, envelope checks, duplicates removed
  payments_checked         every sent payment with its parsed fields and `reasons` (audit table)
  silver_payments          payments that passed every check
  quarantine_payments      payments that failed, with the raw text and every reason
  gold_sla_per_minute      sent / acked / breached / duplicated per minute, breach rate
  gold_ack_latency         p50 / p95 / max ack latency per minute
  gold_corridor_volume     valid payment count and value per sender -> receiver corridor
  gold_quality_scorecard   injected faults caught by the checks, and false positives

Configuration (pipeline settings -> configuration):
  lakehouse.landing_path   the Volume folder upload.py writes to,
                           e.g. /Volumes/workspace/payments/landing/events
"""

import sys

import dlt  # provided by the Databricks pipeline runtime
from pyspark.sql import functions as F

try:
    import transforms
except ImportError:  # pipeline root folder not on sys.path: fall back to the configured path
    sys.path.append(spark.conf.get("lakehouse.src_path"))  # noqa: F821 (spark is injected)
    import transforms

LANDING = spark.conf.get("lakehouse.landing_path")  # noqa: F821


@dlt.table(comment="Raw pimon events exactly as uploaded, one row per JSON line.",
           table_properties={"quality": "bronze"})
def bronze_events():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(transforms.EVENT_SCHEMA)
        .load(LANDING)
        .select("*", F.col("_metadata.file_path").alias("source_file"),
                F.current_timestamp().alias("ingested_at"))
    )


@dlt.table(comment="Events with a parsed time, envelope checks applied and duplicates removed.",
           table_properties={"quality": "silver"})
@dlt.expect_all_or_drop(transforms.EVENT_EXPECTATIONS)
def silver_events():
    events = transforms.with_event_time(dlt.read_stream("bronze_events"))
    return transforms.dedupe_events(events, streaming=True)


@dlt.table(comment="Every sent payment with parsed fields and the reasons it failed (empty = valid).",
           table_properties={"quality": "silver"})
def payments_checked():
    return transforms.parse_payments(dlt.read_stream("silver_events"))


@dlt.table(comment="Payments that passed every check.", table_properties={"quality": "silver"})
def silver_payments():
    return transforms.valid_payments(dlt.read_stream("payments_checked"))


@dlt.table(comment="Payments that failed at least one check, with the raw text and every reason.",
           table_properties={"quality": "silver"})
@dlt.expect_all_or_fail({"has_a_reason": "size(reasons) > 0"})
def quarantine_payments():
    return transforms.quarantined_payments(dlt.read_stream("payments_checked"))


@dlt.table(comment="Sent, acked, breached and duplicated messages per minute.", table_properties={"quality": "gold"})
def gold_sla_per_minute():
    return transforms.sla_per_minute(dlt.read("silver_events"))


@dlt.table(comment="p50 / p95 / max ack latency per minute, in milliseconds.", table_properties={"quality": "gold"})
def gold_ack_latency():
    return transforms.ack_latency_per_minute(dlt.read("silver_events"))


@dlt.table(comment="Valid payment volume per sender -> receiver corridor.", table_properties={"quality": "gold"})
def gold_corridor_volume():
    return transforms.corridor_volume(dlt.read("silver_payments"))


@dlt.table(comment="Injected faults caught by the checks; 'none' row = valid messages wrongly quarantined.",
           table_properties={"quality": "gold"})
def gold_quality_scorecard():
    return transforms.quality_scorecard(dlt.read("payments_checked"))
