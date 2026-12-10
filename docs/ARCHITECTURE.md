# Architecture

## Components

| Component | Where | What it does |
|---|---|---|
| Generator Job | `ingestion/src/generator/txn_generator.py`, `ingestion/resources/txn_generator.job.yml` | One run writes one JSON-lines file every `interval_seconds` (default 1) for `duration_minutes` (default 120), then exits. The loop is inside the run: the Job has no schedule. Rows per file = `txns_per_file × random(1 − v, 1 + v)` (v = `variation_pct`, default 40%) |
| Landing Volume | `ingestion/resources/landing.volume.yml` | Where the files land. Files are written under a hidden `_inflight_` name and renamed, so Auto Loader never reads a half-written file |
| Continuous SDP | `ingestion/src/pipeline/transactions.py` | Auto Loader into `transactions_raw` (bronze), then `transactions_silver` (typed, validated, **change data feed on**). A one-time `history_backfill` flow copies `transactions_history` into silver. Both streaming flows use `pipelines.trigger.interval = 1 second` |
| Feature Views | notebook Labs 2/3, or `rtml/src/setup_features.py` | 5 batch features (7/30-day daily slides) + 13 streaming aggregations (rolling 1 min–24 h), all from silver |
| Streaming materialization | `fe.materialize_features(..., trigger=StreamingMode())` | A Databricks-managed continuous pipeline reads silver's change feed and upserts into Lakebase (`STREAMING_MODE_TYPE_MBM`) |
| Online store | Lab 1 | Lakebase (Postgres) project named like the store; one Postgres database per catalog, one schema per UC schema, tables `fraud_stream_online_*` |
| Models | Lab 3 / `rtml/src/train_and_register.py` | Offline-only baseline vs combined champion; identical split/recipe, paired MLflow runs, final refit and feature lineage. Serving resolves the exact champion version |
| Serving | Lab 3 / 5 | Model endpoint (automatic feature lookup) and a feature endpoint (raw live features) |
| Monitor app | `app/` | FastAPI + Chart.js. Reads Lakebase every second, scores through both endpoints, can drop a burst into the Volume |

## App story and experiment contract

Overview / architecture opens first and links to four stages: Upstream data, Feature engineering, Train & deploy, and Inference / live monitor. Each stage explains what and how, with workspace asset links captured by `build_context` at app deployment. The existing live charts/simulator/burst action are preserved.

Training creates one parent comparison run and two child runs, `offline_only` and `online_plus_offline`. Both share sorted transaction IDs, the same stratified random 80/20 split (seed 42), identical XGBoost settings, request fields and batch features. A SHA-256 hash of the test IDs is logged to both runs. Metrics: ROC-AUC, average precision (displayed as PR-AUC), and precision/recall among exactly the highest-scoring 0.5% of test rows (rounded up). Holdout evaluation precedes the fixed-recipe refit on all rows. Synthetic labels and a random split are demonstration limitations; production requires time-based validation with delayed labels.

Both versions are registered. The combined version records its paired baseline version and comparison ID, then becomes `champion`; the serving task checks its feature-set tag. The app only compares versions with matching comparison IDs and test-ID hashes; no fabricated uplift or comparison against an unrelated old model. It separately checks whether the endpoint configuration references the champion. Metrics are a deploy-time snapshot, not live MLflow polling.

### Alternative streaming inputs

The workshop uses Auto Loader on files, but the upstream tab also links to documentation for:

* Kafka/MSK topics consumed into Lakeflow streaming tables: https://docs.databricks.com/aws/en/connect/streaming/kafka/faq/
* Amazon Kinesis through Structured Streaming: https://docs.databricks.com/aws/en/connect/streaming/kinesis/index/
* Managed Lakeflow Connect streaming connectors: https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/streaming-overview/
* Zerobus Ingest, producer push directly to Delta: https://docs.databricks.com/aws/en/ingestion/zerobus-overview/
* Kafka-backed Feature View Streams for a different freshness path: https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/

These alternatives are explanatory only; no Kafka, Kinesis or Zerobus infrastructure is provisioned.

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
- **Two feature families.** Streaming Feature Views on a Delta source materialize online only; training reconstructs their past values from silver. Batch Feature Views use `SlidingWindow` with a 1-day slide and `TableTrigger`, persisted to `fraud_batch_offline_*` and copied into `fraud_batch_online_*` for model serving. Request amount/channel are common to both models. Offline-only means no streaming features, not no request inputs.
- **Separate materialization calls.** Streaming features use rolling windows and `StreamingMode`; batch features use sliding windows and `TableTrigger`. The raw feature-inspection endpoint remains streaming-only, while the model's lineage includes both families.
- **Request-time features are declared.** Model Serving hands the model only declared features, so `transaction_amount` and `is_online` are `RequestSource` features named like their columns.
- **A learnable synthetic label.** Online and amount above 1200 is fraud 2% of the time, and card-testing bursts (12 online transactions in 10 minutes) are fraud. A random label would give AUC ~0.5; this one gives ~0.93.
- **Score as probability.** The model is logged with `pyfunc_predict_fn="predict_proba"`, which returns `[P(legit), P(fraud)]`.

## Latency

> [!CAUTION]
> **Workshop latency, not production latency.** These seconds come from the Kafka-free path this workshop uses: files, [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/), a pipeline, then the Delta [change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/) read by micro-batch materialization. Real event streams are much faster: Feature Views on a Kafka `StreamSource` deliver a [p99 end-to-end latency of about 200 milliseconds](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/).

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
