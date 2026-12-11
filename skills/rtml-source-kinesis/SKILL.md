---
name: rtml-source-kinesis
description: Re-point the RTML fraud workshop's upstream from the synthetic file feed to an external Amazon Kinesis Data Stream, either through the ingestion pipeline (C1) or a Feature Views Stream (C2). Read this skill when the user wants the workshop to consume Kinesis.
---

# RTML workshop: ingest an external Kinesis stream (Path C)

Read `docs/CUSTOMIZE_DATA_SOURCE.md` first: section 2 is the silver contract to preserve, section 3 the Kinesis config values, section 4 the files to touch. Kinesis is AWS only; stop and say so if the workspace is on another cloud.

## 0. Start from the app's saved config

The live monitor app's **Customize** tab validates the config values against the workspace and saves them to `/Volumes/<catalog>/<schema>/landing/_customize/source_config.json` (default `main.rtml_workshop`). Read it first (`readAssetById` with assetType `file` and the full path):

* `path` must be `C1` or `C2` and picks the section below; if it's another path, stop and point the user to the matching skill.
* Use `values` as the answers to step 1: `stream_name` or `stream_arn`, `region`, `uc_connection`, `service_credential`, `consumer_mode`, the `map_<contract column>` fields, `label_*`, `history_*` and `burst`.
* `checks` lists what the app verified (the connection's existence, type and region): trust `ok`; confirm each `warn` with the user; re-check anything older than a day (`validated_at`). The streaming-read test below is still required.
* No file: ask the user to fill the Customize tab, or collect the values below by hand.

## 1. Collect inputs (ask only for what's missing)

* Stream name or ARN (`streamName` or `streamARN`, never both) and its AWS region.
* A Unity Catalog **service credential** whose IAM role has `ListShards`, `GetRecords` and `GetShardIterator` on the stream, and a **connection of type `KINESIS`** that references it. If either is missing, give the user (or an admin) the commands below; creating a connection needs CREATE CONNECTION on the metastore.
  ```sql
  CREATE CONNECTION IF NOT EXISTS `rtml-kinesis` TYPE KINESIS
  OPTIONS (aws_region '<region>', credential '<service_credential>');
  GRANT USE CONNECTION ON CONNECTION `rtml-kinesis` TO `<run-as principal>`;
  GRANT ACCESS ON SERVICE CREDENTIAL `<service_credential>` TO `<run-as principal>`;
  ```
* Record format (usually JSON in `data`) and the field mapping to the contract columns.
* Starting position (default `latest`) and consumer mode (`polling` default, `efo` for dedicated per-shard throughput).
* Freshness need (Q2): **C1** (pipeline into silver, tens of seconds) by default; **C2** (Feature Views Stream) if the user wants the managed Stream.
* History and labels (Q3), and whether the burst demo may put records on the stream (Q4).

Before editing, test the connection on serverless with a short streaming read that decodes a few records. With `databricks.connection`, do **not** set `region`, `serviceCredential`, `awsAccessKey`/`awsSecretKey`, `roleArn` or `endpoint`: the stream fails with `KINESIS_UC_CONNECTION_OPTION_CONFLICT`. The connection's `aws_region` wins over the region in an ARN. Stop and report if the test fails.

## 2. C1 (default): the pipeline reads Kinesis into silver

1. **`ingestion/src/pipeline/transactions.py`**: replace the Auto Loader bronze table with:
   ```python
   raw = (spark.readStream.format("kinesis")
          .option("databricks.connection", spark.conf.get("kinesis_connection"))
          .option("streamName", spark.conf.get("kinesis_stream"))
          .option("initialPosition", "latest")
          .load())
   ```
   Decode `data` (binary) with `from_json(col("data").cast("string"), schema)`, keep `partitionKey`, `sequenceNumber` and `approximateArrivalTimestamp` for lineage, add `_ingested_at`. Keep `LOW_LATENCY`. Map to the contract in `live_stream`.
   If the pipeline's runtime doesn't accept `databricks.connection` (UC connections for Kinesis need Databricks Runtime 19+), fall back to `.option("serviceCredential", ...)` plus `.option("region", ...)`, and tell the user.
2. **`ingestion/resources/txn_pipeline.pipeline.yml`**: replace `landing_path` with `kinesis_connection` and `kinesis_stream`; keep `history_table`.
3. **History, `start_feed.py`, generator, Volume, notebooks, variables**: same as Path A steps 3–8 in `skills/rtml-source-databricks-table/SKILL.md`.
4. **Burst and sync check**: if allowed, `put_records` onto the stream (boto3 with the customer's producer credentials from a secret scope, partition key = `customer_id`) instead of writing a file; otherwise hide the burst button and skip the write-based check.

## 3. C2: Feature Views Stream on Kinesis

1. Use the same `KINESIS` connection.
2. **`rtml/src/setup_features.py`**: create the Stream once (reuse it if it exists):
   `create_stream(name="<catalog>.<schema>.<stream>", source_config=KinesisStreamConfig(stream_names=StreamNameList(names=["<stream>"])), connection_config=StreamConnectionConfig(uc_connection_name="rtml-kinesis"), schema_config=DirectSchemas(payload_schema=SchemaConfig(json_schema=...)), ingestion_config=IngestionConfig(ingestion_destination=IngestionDestination(delta_table_name="<catalog>.<schema>.transactions_ingestion"), backfill_source=StreamBackfillSource(delta_table_name="<catalog>.<schema>.transactions_history")))`.
   Kinesis Streams take only `payload_schema` (the partition key is a plain string column). Define features on `StreamSource(full_name=...)` with prefixed columns; check the docs' `StreamSource` examples for the exact prefix on Kinesis payload fields before writing them (Kafka uses `value.`).
3. **Backfill**: the history table needs a `stream_record_timestamp` TIMESTAMP (UTC) column and must overlap the live stream by at least an hour. The Kinesis metadata columns passed through are `kinesis_stream`, `kinesis_shard_id`, `kinesis_sequence_number`.
4. **Training, `start_feed.py`, silver, app**: as in Path B2 steps 4–7 of `skills/rtml-source-kafka/SKILL.md`.
5. The docs give a p99 ~200 ms figure for `StreamSource` in general but don't state one for Kinesis. Don't promise sub-second; measure it with the app's lag chart and report.

## 4. Validate

* Connection test from step 1 succeeds on serverless.
* `databricks bundle validate --strict` passes.
* C1: `transactions_silver` gets `stream` rows after a test `put_record`; change data feed is on.
* C2: the ingestion table fills (first write takes a few minutes); streaming features are materialized and move after a test record.
* `smoke_test` passes (or its write-based check is skipped by design), and the app shows upserts.

## Gotchas

* Kinesis retention is short (24 h default): it can't supply 90 days of training history; use a historical table or the synthetic history.
* Polling consumers share 2 MB/s per shard with other consumers; prefer `efo` if other apps read the stream.
* Keep the red latency disclaimers accurate for the chosen path.

Docs: [Kinesis connector](https://docs.databricks.com/aws/en/connect/streaming/kinesis/index/), [Kinesis authentication](https://docs.databricks.com/aws/en/connect/streaming/kinesis/authentication/), [Spark API options (Kinesis)](https://docs.databricks.com/aws/en/spark/api-options/), [Set up a Stream](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams/), [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/), [Unity Catalog connections](https://docs.databricks.com/aws/en/connect/uc-connections/).
