"""Continuous Spark Declarative Pipeline (SDP) for the RTML workshop (replaces the Kafka Stream).

    landing Volume (JSON files)
        |  Auto Loader (streaming read, continuous)
        v
    transactions_raw      bronze: the files as they arrived, typed loosely, plus file + ingestion time
        |  cast + validate
        v
    transactions_silver   silver: typed, validated events. Change Data Feed ON.
        ^
        |  one-time backfill flow
    transactions_history  (created by the workshop notebook: 90 days of labeled history)

`transactions_silver` is what the workshop's streaming Feature Views read: a `DeltaTableSource` with
`StreamingMode()` consumes its Change Data Feed and keeps the online store fresh. The same table also
holds the labels for training (history + live), so training and serving see the same data.

Don't full-refresh this pipeline once feature materialization is running: it would re-emit the history
into the change feed.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")
HISTORY_TABLE = spark.conf.get("history_table")

# Raw layout of the files. The timestamp stays a string here; silver casts it.
RAW_SCHEMA = """
    transaction_id STRING,
    customer_id STRING,
    merchant_id STRING,
    transaction_amount DOUBLE,
    transaction_timestamp STRING,
    merchant_category STRING,
    is_online BOOLEAN,
    country_code STRING,
    is_fraud INT,
    _rescued_data STRING
"""

# Streaming flows in a continuous pipeline start a micro-batch every 5 s by default, and bronze -> silver are two
# flows in series, so a file could wait up to ~10 s before it even reaches silver. 1 s keeps both hops short.
LOW_LATENCY = {"pipelines.trigger.interval": "1 second"}

SILVER_COLUMNS = [
    "transaction_id", "customer_id", "merchant_id", "transaction_amount", "transaction_timestamp",
    "merchant_category", "is_online", "country_code", "is_fraud",
]


# ---------------------------------------------------------------------------------------------------------
# Bronze: Auto Loader over the landing Volume
# ---------------------------------------------------------------------------------------------------------
@dp.table(
    name="transactions_raw",
    comment="Bronze: raw transaction files from the landing Volume, ingested continuously with Auto Loader.",
    table_properties={"quality": "bronze"},
    spark_conf=LOW_LATENCY,
)
def transactions_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("pathGlobFilter", "*.json")      # skips the hidden _inflight_* files the generator is still writing
        .schema(RAW_SCHEMA)                      # explicit schema; records that don't fit land in _rescued_data
        .load(LANDING_PATH)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )


# ---------------------------------------------------------------------------------------------------------
# Silver: typed + validated. Two flows feed one table: one-time history backfill + the live stream.
# Change Data Feed is required: it is what the streaming Feature Views consume.
# ---------------------------------------------------------------------------------------------------------
dp.create_streaming_table(
    name="transactions_silver",
    comment="Silver: validated card transactions (history backfill + live stream). Source of the streaming Feature Views and the training labels.",
    table_properties={"quality": "silver", "delta.enableChangeDataFeed": "true"},
    expect_all_or_drop={
        "has_transaction_id": "transaction_id IS NOT NULL",
        "has_customer_id": "customer_id IS NOT NULL",
        "has_timestamp": "transaction_timestamp IS NOT NULL",
        "positive_amount": "transaction_amount > 0",
    },
)


@dp.append_flow(target="transactions_silver", name="history_backfill", once=True)
def history_backfill():
    """Runs once: copies the labeled 90-day history so training has history to compute features from."""
    return (
        spark.read.table(HISTORY_TABLE)
        .select(
            *SILVER_COLUMNS,
            F.lit("history").alias("record_source"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.append_flow(target="transactions_silver", name="live_stream", spark_conf=LOW_LATENCY)
def live_stream():
    """Continuous: every file the generator (or the notebook) drops in the Volume."""
    return (
        spark.readStream.table("transactions_raw")
        .filter("_rescued_data IS NULL")         # malformed records stay in bronze for inspection
        .select(
            "transaction_id", "customer_id", "merchant_id", "transaction_amount",
            F.col("transaction_timestamp").cast("timestamp").alias("transaction_timestamp"),
            "merchant_category", "is_online", "country_code", "is_fraud",
            F.lit("stream").alias("record_source"),
            F.col("_ingested_at").alias("ingested_at"),
        )
    )
