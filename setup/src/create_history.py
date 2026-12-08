"""Setup task 1: the labeled 90-day history (Step 2a of the workshop notebook), as a job task.

Creates <catalog>.<schema>.transactions_history with 1,000,000 normal transactions plus 150 card-testing
bursts labeled fraud. The ingestion pipeline copies it into transactions_silver once (history_backfill flow).

Re-runnable: if the table already has rows it is left as is, so the silver backfill and the trained model
stay consistent with it.
"""
import argparse
import re

from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--schema", required=True)
a = p.parse_args()
for label, value in [("catalog", a.catalog), ("schema", a.schema)]:
    if not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError(f"{label} '{value}': use only letters, digits and underscores")

spark = SparkSession.builder.getOrCreate()
history = f"`{a.catalog}`.`{a.schema}`.transactions_history"

if spark.catalog.tableExists(f"{a.catalog}.{a.schema}.transactions_history") and spark.table(history).limit(1).count() > 0:
    print(f"{history} already exists with data: keeping it")
else:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {history} (
            transaction_id STRING, customer_id STRING, merchant_id STRING,
            transaction_amount DOUBLE, transaction_timestamp TIMESTAMP,
            merchant_category STRING, is_online BOOLEAN, country_code STRING, is_fraud INT
        )""")

    # Normal traffic: 1,000,000 transactions over the last 90 days.
    # Learnable label: online AND amount > 1200 is fraud 2% of the time; everything else is legitimate.
    spark.sql(f"""
        INSERT INTO {history}
        SELECT
            uuid(), customer_id, merchant_id, amount, ts, category, is_online, country,
            CASE WHEN is_online AND amount > 1200 AND rand() < 0.02 THEN 1 ELSE 0 END
        FROM (
            SELECT
                concat('CUST_', cast(floor(rand() * 5000) AS STRING)) AS customer_id,
                concat('MERCH_', cast(floor(rand() * 500) AS STRING)) AS merchant_id,
                round(rand() * 2000 + 1, 2) AS amount,
                current_timestamp() - make_interval(0, 0, 0, floor(rand() * 90), floor(rand() * 24), floor(rand() * 60), floor(rand() * 60)) AS ts,
                (array('grocery','electronics','travel','dining','gas','entertainment','online_retail'))[floor(rand() * 7)] AS category,
                rand() > 0.6 AS is_online,
                (array('US','UK','DE','FR','JP','BR','IN'))[floor(rand() * 7)] AS country
            FROM range(1000000)
        )""")

    # Card-testing bursts: 150 customers x 12 online transactions within 10 minutes, labeled fraud.
    spark.sql(f"""
        INSERT INTO {history}
        SELECT
            uuid(),
            concat('CUST_', cast(b.cust AS STRING)),
            concat('MERCH_', cast(floor(rand() * 500) AS STRING)),
            round(rand() * 1600 + 400, 2),
            b.burst_start + make_interval(0, 0, 0, 0, 0, floor(rand() * 10), floor(rand() * 60)),
            (array('electronics','online_retail'))[floor(rand() * 2)],
            true,
            (array('US','UK','DE','FR','JP','BR','IN'))[floor(rand() * 7)],
            1
        FROM (
            SELECT floor(rand() * 5000) AS cust,
                   current_timestamp() - make_interval(0, 0, 0, 1 + floor(rand() * 88), floor(rand() * 24), 0, 0) AS burst_start
            FROM range(150)
        ) b
        CROSS JOIN range(12)""")

row = spark.sql(f"SELECT count(*) AS n, round(avg(is_fraud) * 100, 1) AS pct FROM {history}").first()
print(f"{history}: {row.n:,} transactions, {row.pct}% fraud")
