"""
Pillar 3 — Task 3.1: Apache Spark event processing.

Processes all 12 monthly event_stream JSONL files (~100K events) into five
aggregated Parquet tables for the executive analytics dashboard.

Run: python solutions/submissions/harshitha-gajjala/03_big_data/spark_pipeline.py

WINDOWS NOTES (both worked around without any external binary download):
1. PYSPARK_PYTHON is pinned to sys.executable below, BEFORE the SparkSession
   is created. Without this, Spark's executor spawns a bare "python"/
   "python3" subprocess, which on this machine resolves to the Windows Store
   app-execution-alias stub instead of the venv interpreter, and every task
   fails with "Python worker failed to connect back." Pinning to
   sys.executable is portable (no hardcoded path) and fixes it on any machine.
2. Spark's usual local-file path (wildcard glob reads, Parquet writes) goes
   through Hadoop's FileSystem abstraction, which on Windows needs a native
   winutils.exe/hadoop.dll that isn't installed here. The standard fix is to
   download those binaries from a third-party GitHub mirror (Apache doesn't
   ship Windows natives) — deliberately avoided here since that means
   executing an unverified third-party binary. Confirmed the alternative
   `spark.hadoop.hadoop.native.lib=false` config does NOT avoid it either
   (Hadoop's Globber still calls the native Windows ACL check directly).
   Instead: (a) files are read via plain Python (glob + open), turned into
   an RDD of JSON-text lines, and handed to spark.read.schema(...).json(rdd)
   — no Hadoop FileSystem touches local paths for reads; (b) each output
   table is small post-aggregation, so it's collected via .toPandas() and
   written with pandas/pyarrow's to_parquet() (including Hive-style
   partition_cols) instead of Spark's native Hadoop-backed writer. The
   expensive distributed processing (100K-row load, joins, window functions,
   aggregations) still happens entirely in Spark — only the tiny final I/O
   steps route around Hadoop's Windows gap.
JAVA_HOME must still point at a JDK 17 install — that's an environment
prerequisite, not something the script can safely infer.
"""

import os
import sys
import time
import glob
import logging

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, MapType, BooleanType, DoubleType,
)
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

_THIS_FILE = os.path.abspath(__file__)
BASE_DIR = _THIS_FILE
for _ in range(5):  # spark_pipeline.py -> 03_big_data -> harshitha-gajjala -> submissions -> solutions -> repo root
    BASE_DIR = os.path.dirname(BASE_DIR)

EVENTS_DIR = os.path.join(BASE_DIR, "datasets", "events_stream")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs", "results", "harshitha-gajjala", "03_big_data", "spark")

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("event_type", StringType(), nullable=True),
    StructField("project_id", StringType(), nullable=True),
    StructField("user_id", StringType(), nullable=True),
    StructField("timestamp", TimestampType(), nullable=True),
    StructField("payload", MapType(StringType(), StringType()), nullable=True),
])


# ==============================================================================
# STEP 1 — Spark session
# ==============================================================================

def get_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("PresightEventsProcessing")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")  # source timestamps are 'Z' (UTC) — keep all date/hour math in UTC
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ==============================================================================
# STEP 2 — Load events
# ==============================================================================

def load_events(spark: SparkSession, events_dir: str):
    file_paths = sorted(glob.glob(os.path.join(events_dir, "events_*.jsonl")))
    logger.info(f"Found {len(file_paths)} monthly files under {events_dir}")

    lines = []
    for fp in file_paths:
        with open(fp, encoding="utf-8") as f:
            lines.extend(line.strip() for line in f if line.strip())

    rdd = spark.sparkContext.parallelize(lines)
    df = spark.read.schema(EVENT_SCHEMA).json(rdd)
    count = df.count()
    logger.info(f"Loaded {count} raw events from {len(file_paths)} files")
    return df


# ==============================================================================
# STEP 3 — Validate and clean
# ==============================================================================

def validate_events(df):
    raw_count = df.count()

    # VERIFIED: this source data has zero nulls in event_id/user_id and zero
    # duplicate event_ids across all 12 files (checked directly against the
    # raw JSONL before writing this pipeline) — these steps legitimately
    # report 0 dropped here. They're kept as real, vectorised safety checks
    # rather than removed, since a future monthly file is not guaranteed to
    # stay this clean.
    not_null = df.filter(F.col("event_id").isNotNull() & F.col("user_id").isNotNull())
    dropped_nulls = raw_count - not_null.count()
    logger.info(f"Dropped {dropped_nulls} rows with null event_id/user_id ({raw_count} -> {not_null.count()})")

    dedup_window = Window.partitionBy("event_id").orderBy("timestamp")
    deduped = (
        not_null.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    before_dedup = not_null.count()
    after_dedup = deduped.count()
    logger.info(f"Dropped {before_dedup - after_dedup} duplicate event_id rows ({before_dedup} -> {after_dedup})")

    cleaned = (
        deduped
        .withColumn("event_date", F.to_date("timestamp"))
        .withColumn("event_hour", F.hour("timestamp"))
        .withColumn("event_month", F.date_format("timestamp", "yyyy-MM"))
    )
    return cleaned.cache()  # reused across all 5 aggregations below


# ==============================================================================
# STEP 4 — Aggregations
# ==============================================================================

def project_activity_summary(df):
    return (
        df.filter(F.col("project_id").isNotNull())
        .groupBy("project_id")
        .agg(
            F.count(F.lit(1)).alias("total_events"),
            F.sum(F.when(F.col("event_type") == "escalation_raised", 1).otherwise(0)).alias("escalation_count"),
            F.sum(F.when(F.col("event_type") == "task_completed", 1).otherwise(0)).alias("task_completions"),
            F.sum(F.when(F.col("event_type") == "document_uploaded", 1).otherwise(0)).alias("document_uploads"),
            F.max("timestamp").alias("last_event_timestamp"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("event_type").alias("unique_event_types"),
        )
        .orderBy(F.desc("total_events"))
    )


def user_activity_summary(df):
    return (
        df.groupBy("user_id")
        .agg(
            F.sum(F.when(F.col("event_type") == "login", 1).otherwise(0)).alias("login_count"),
            F.sum(F.when(F.col("event_type") == "logout", 1).otherwise(0)).alias("logout_count"),
            F.sum(F.when(~F.col("event_type").isin("login", "logout"), 1).otherwise(0)).alias("actions_taken"),
            F.countDistinct("project_id").alias("projects_touched"),  # countDistinct already excludes NULLs
            F.min("timestamp").alias("first_active"),
            F.max("timestamp").alias("last_active"),
            F.countDistinct("event_date").alias("active_days"),
        )
        .orderBy(F.desc("actions_taken"))
    )


ESCALATION_LOG_SCHEMA = StructType([
    StructField("project_id", StringType()),
    StructField("event_id", StringType()),
    StructField("raised_by", StringType()),
    StructField("raised_at", TimestampType()),
    StructField("severity", StringType()),
    StructField("resolved", BooleanType()),
    StructField("resolved_by", StringType()),
    StructField("resolved_at", TimestampType()),
    StructField("resolution_time_hours", DoubleType()),
])


def _match_escalations_for_project(pdf: pd.DataFrame) -> pd.DataFrame:
    """
    Greedy earliest-available forward match, run per project_id group.

    IMPORTANT — this replaces an earlier rank-aligned approach (pair the
    k-th raise with the k-th resolve per project) that turned out to be
    wrong: checked against the real data (e.g. project PRJ0448) and found
    raised/resolved events do NOT reliably alternate per project — some
    projects have two resolves back-to-back followed by a gap, meaning
    rank-alignment produced physically impossible NEGATIVE resolution
    times for 690 of 1,969 rows (35%). Here, each raise is matched to the
    earliest still-unclaimed resolve that occurs strictly after it; any
    resolve with no eligible earlier raise is an orphan and correctly
    dropped (the table's grain is one row per RAISED escalation, per the
    required output columns — there's no slot for an unattached resolve).
    A raise with no later unclaimed resolve remains resolved = False.
    """
    project_id = pdf["project_id"].iloc[0]
    raised = pdf[pdf["event_type"] == "escalation_raised"].sort_values("timestamp").to_dict("records")
    resolved = pdf[pdf["event_type"] == "escalation_resolved"].sort_values("timestamp").to_dict("records")

    unclaimed = list(resolved)
    rows = []
    for r in raised:
        match_idx = next((i for i, res in enumerate(unclaimed) if res["timestamp"] > r["timestamp"]), None)
        if match_idx is not None:
            res = unclaimed.pop(match_idx)
            rows.append({
                "project_id": project_id,
                "event_id": r["event_id"],
                "raised_by": r["user_id"],
                "raised_at": r["timestamp"],
                "severity": r["severity"],
                "resolved": True,
                "resolved_by": res["resolved_by_payload"],
                "resolved_at": res["timestamp"],
                "resolution_time_hours": (res["timestamp"] - r["timestamp"]).total_seconds() / 3600.0,
            })
        else:
            rows.append({
                "project_id": project_id,
                "event_id": r["event_id"],
                "raised_by": r["user_id"],
                "raised_at": r["timestamp"],
                "severity": r["severity"],
                "resolved": False,
                "resolved_by": None,
                "resolved_at": None,
                "resolution_time_hours": None,
            })
    return pd.DataFrame(rows, columns=[f.name for f in ESCALATION_LOG_SCHEMA.fields])


def escalation_log(df):
    esc_events = (
        df.filter(F.col("event_type").isin("escalation_raised", "escalation_resolved"))
        .select(
            "project_id", "event_id", "event_type", "user_id", "timestamp",
            F.col("payload")["severity"].alias("severity"),
            F.col("payload")["resolved_by"].alias("resolved_by_payload"),
        )
    )
    return esc_events.groupBy("project_id").applyInPandas(
        _match_escalations_for_project, schema=ESCALATION_LOG_SCHEMA
    )


def daily_event_volume(df):
    counts = df.groupBy("event_date", "event_type").agg(F.count(F.lit(1)).alias("event_count"))
    cumulative_window = Window.partitionBy("event_type").orderBy("event_date")
    counts = counts.withColumn("cumulative_count", F.sum("event_count").over(cumulative_window))
    return counts.orderBy(F.asc("event_date"), F.desc("event_count"))


def peak_usage_analysis(df):
    return (
        df.groupBy("event_date", "event_hour")
        .agg(
            F.count(F.lit(1)).alias("total_events"),
            F.countDistinct("user_id").alias("unique_users"),
            F.countDistinct("event_type").alias("event_types_per_hour"),
        )
        .orderBy(F.desc("total_events"))
        .limit(20)
    )


# ==============================================================================
# STEP 5 — Write outputs
# ==============================================================================

def write_parquet(df, name: str, output_dir: str, partition_by: str = None):
    """
    Writes via pandas/pyarrow rather than Spark's native (Hadoop-backed)
    writer — see the Windows notes in this file's module docstring. Safe
    here because every one of these 5 tables is a small aggregated result
    (tens to a few thousand rows), well within collecting to the driver.
    """
    path = os.path.join(output_dir, name)
    pdf = df.toPandas()
    count = len(pdf)

    if os.path.exists(path):
        import shutil
        shutil.rmtree(path)  # emulate Spark's overwrite mode
    os.makedirs(path, exist_ok=True)

    if partition_by:
        pdf.to_parquet(path, engine="pyarrow", partition_cols=[partition_by], index=False)
    else:
        pdf.to_parquet(os.path.join(path, "part-000.parquet"), engine="pyarrow", index=False)

    logger.info(f"Wrote {name}: {count} rows -> {path}" + (f" (partitioned by {partition_by})" if partition_by else ""))
    return count


# ==============================================================================
# PIPELINE ENTRY POINT
# ==============================================================================

def run_pipeline():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    pipeline_start = time.time()
    timings = {}

    spark = get_spark_session()

    t0 = time.time()
    raw = load_events(spark, EVENTS_DIR)
    total_rows = raw.count()
    timings["load"] = time.time() - t0

    t0 = time.time()
    clean = validate_events(raw)
    clean_count = clean.count()
    timings["validate"] = time.time() - t0

    t0 = time.time()
    write_parquet(project_activity_summary(clean), "project_activity_summary", OUTPUT_DIR)
    timings["project_activity_summary"] = time.time() - t0

    t0 = time.time()
    write_parquet(user_activity_summary(clean), "user_activity_summary", OUTPUT_DIR)
    timings["user_activity_summary"] = time.time() - t0

    t0 = time.time()
    esc_log = escalation_log(clean)
    write_parquet(esc_log, "escalation_log", OUTPUT_DIR, partition_by="severity")
    timings["escalation_log"] = time.time() - t0

    t0 = time.time()
    write_parquet(daily_event_volume(clean), "daily_event_volume", OUTPUT_DIR, partition_by="event_date")
    timings["daily_event_volume"] = time.time() - t0

    t0 = time.time()
    write_parquet(peak_usage_analysis(clean), "peak_usage_analysis", OUTPUT_DIR)
    timings["peak_usage_analysis"] = time.time() - t0

    total_time = time.time() - pipeline_start

    logger.info("=" * 60)
    logger.info("PERFORMANCE BASELINE")
    logger.info("=" * 60)
    logger.info(f"Total rows processed: {total_rows} (raw) / {clean_count} (cleaned)")
    for step, elapsed in timings.items():
        logger.info(f"  {step:28s}: {elapsed:6.2f}s")
    logger.info(f"Total execution time: {total_time:.2f}s")
    logger.info(f"Throughput: {total_rows / total_time:,.0f} events/second")

    spark.stop()
    logger.info("Spark pipeline complete.")


if __name__ == "__main__":
    run_pipeline()
