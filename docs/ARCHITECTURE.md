# Architecture

## Components

| Component | Where | What it does |
|---|---|---|
| Generator Job | `ingestion/src/generator/txn_generator.py`, `ingestion/resources/txn_generator.job.yml` | One run writes one JSON-lines file every `interval_seconds` (default 1) for `duration_minutes` (default 120), then exits. The loop is inside the run: the Job has no schedule. Rows per file = `txns_per_file × random(1 − v, 1 + v)` (v = `variation_pct`, default 40%) |
| Landing Volume | `ingestion/resources/landing.volume.yml` | Where the files land. Files are written under a hidden `_inflight_` name and renamed, so Auto Loader never reads a half-written file |
| Continuous SDP | `ingestion/src/pipeline/transactions.py` | Auto Loader into `transactions_raw` (bronze), then `transactions_silver` (typed, validated, **change data feed on**). A one-time `history_backfill` flow copies `transactions_history` into silver. Both streaming flows use `pipelines.trigger.interval = 1 second` |
| Feature Views | notebook Lab 2, or `rtml/src/setup_features.py` | 13 streaming aggregations (`DeltaTableSource` on silver, rolling windows 1 min to 24 h) |
| Streaming materialization | `fe.materialize_features(..., trigger=StreamingMode())` | A Databricks-managed continuous pipeline reads silver's change feed and upserts into Lakebase (`STREAMING_MODE_TYPE_MBM`) |
| Online store | Lab 1 | Lakebase (Postgres) project named like the store; one Postgres database per catalog, one schema per UC schema, tables `fraud_stream_online_*` |
| Model | Lab 3 | XGBoost trained with `create_training_set` (point-in-time), logged with `fe.log_model` so the endpoint knows its features |
| Serving | Lab 3 / 5 | Model endpoint (automatic feature lookup) and a feature endpoint (raw live features) |
| Monitor app | `app/` | FastAPI + Chart.js. Reads Lakebase every second, scores through both endpoints, can drop a burst into the Volume |

## Data contract

A file line, and a row of `transactions_history`:

| Column | Type | Notes |
|---|---|---|
| `transaction_id` | string | unique |
| `customer_id` | string | the entity key of every Feature View |
| `merchant_id` | string | |
| `transaction_amount` | double | must be > 0 |
| `transaction_timestamp` | timestamp (ISO string in files) | the event time; Feature Views are time-series on it |
| `merchant_category`, `country_code` | string | |
| `is_online` | boolean | |
| `is_fraud` | int (0/1) | the training label; synthetic here, arrives later (chargebacks) in real life |

To use your own data, produce a table with these columns (or change the Feature Views and the model columns) and keep change data feed on.

## Design decisions

- **One table for features and labels.** `transactions_silver` holds history and live rows, so training and serving read the same data and there is no second copy to keep in sync.
- **No offline copy of the features.** Streaming Feature Views on a Delta source materialize to the online store only. Training computes values point in time from the silver table.
- **Rolling windows only.** On a `DeltaTableSource`, streaming aggregations support rolling windows (Count, Sum, Avg, Min, Max, StddevPop).
- **Request-time features are declared.** Model Serving hands the model only declared features, so `transaction_amount` and `is_online` are `RequestSource` features named like their columns.
- **A learnable synthetic label.** Online and amount above 1200 is fraud 2% of the time, and card-testing bursts (12 online transactions in 10 minutes) are fraud. A random label would give AUC ~0.5; this one gives ~0.93.
- **Score as probability.** The model is logged with `pyfunc_predict_fn="predict_proba"`, which returns `[P(legit), P(fraud)]`.

## Latency

Defaults: a file per second, SDP flows on a 1 s trigger. Measured per hop:

| Hop | p50 | p95 | Where it comes from |
|---|---|---|---|
| Event → file | 0.5 s | ~1 s | The generator stamps the event, then writes the file |
| File → silver | 1.9 s | 2.5 s | Auto Loader + two flows in series, each on a 1 s trigger (the default 5 s each would add up to ~10 s) |
| Event → silver | 2.5 s | 3.0 s | The two above |
| Event → Lakebase commit | 8.8 s | 11.4 s | + the Feature Views' managed pipeline, a micro-batch every ~5 s (batch ~1.5 s, Lakebase write ~20 ms) |
| File → value in the feature endpoint | ~12 s | | `rtml/tools/sync_check.py` |

How to measure it yourself:
- **Hops up to silver:** notebook Lab 5c. The file name carries the write time (`txns_<UTC timestamp>_<id>.json`), bronze has `_source_file` and `_ingested_at`.
- **Silver → Lakebase:** every online row has `commit_time` and `event_time`; the lag is their difference. The app charts it.
- **End to end:** `sync_check.py`, or the burst in Lab 5b.

The managed materialization interval isn't tunable today (`StreamingMode(freshness_target=..., shuffle_partitions=...)` is accepted but made no difference in tests), and editing that pipeline's settings breaks it. Tune upstream instead: generator cadence and SDP trigger.

Real-time mode (~200 ms) needs a Kafka `StreamSource`; a Delta source runs as micro-batch.

## Permissions the app needs

The app runs as its own service principal. `app/deploy_app.py` declares the resources (`CAN_QUERY` on both endpoints, `WRITE_VOLUME` on the landing Volume, the Lakebase database with `CAN_CONNECT_AND_CREATE`) and then grants the service principal read access to the online schema, as the online store's owner:

```sql
GRANT USAGE ON SCHEMA <schema> TO "<app service principal client id>";
GRANT SELECT ON ALL TABLES IN SCHEMA <schema> TO "<app service principal client id>";
ALTER DEFAULT PRIVILEGES IN SCHEMA <schema> GRANT SELECT ON TABLES TO "<app service principal client id>";
```
