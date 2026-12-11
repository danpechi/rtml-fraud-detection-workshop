---
name: rtml-source-kafka
description: Re-point the RTML fraud workshop's upstream from the synthetic file feed to an external Kafka stream (Confluent, Amazon MSK, self-managed), either through the ingestion pipeline (B1) or a Feature Views Stream with sub-second freshness (B2). Read this skill when the user wants the workshop to consume Kafka topics.
---

# RTML workshop: ingest an external Kafka stream (Path B)

Read `docs/CUSTOMIZE_DATA_SOURCE.md` first: section 2 is the silver contract to preserve, section 3 the Kafka config values, section 4 the files to touch.

## 0. Start from the app's saved config

The live monitor app's **Customize** tab validates the config values against the workspace and saves them to `/Volumes/<catalog>/<schema>/landing/_customize/source_config.json` (default `main.rtml_workshop`). Read it first (`readAssetById` with assetType `file` and the full path):

* `path` must be `B1` or `B2` and picks the section below; if it's another path, stop and point the user to the matching skill.
* Use `values` as the answers to step 1: `bootstrap_servers`, `topic`, `message_format`, `schema_registry_url`, `auth`, `secret_scope`, `secret_user_key`, `secret_password_key`, `service_credential`, `keystore_path`, `truststore_path`, `uc_connection`, the `map_<contract column>` fields, `label_*`, `history_*` and `burst`.
* `checks` lists what the app verified: trust `ok`; confirm each `warn` with the user (an unreachable broker from the app is common, the pipeline's serverless network differs, so still run the connectivity test below); re-check anything older than a day (`validated_at`).
* No file: ask the user to fill the Customize tab, or collect the values below by hand.

## 1. Collect inputs (ask only for what's missing)

* Bootstrap servers, topic(s), and the subscription mode (`subscribe`, `subscribePattern`/`subscribe_pattern`, or `assign`).
* Auth: SASL/SCRAM, SASL/PLAIN, MSK IAM, or mTLS. Never put secrets in code or YAML: use a secret scope (B1) or a Unity Catalog connection of type `KAFKA` (B2).
* Message format: JSON, Avro or Protobuf, and the field mapping to the contract columns (`customer_id`, `transaction_timestamp`, `transaction_amount`, `is_online`, `transaction_id`, `is_fraud`).
* Freshness need (Q2): seconds are fine → **B1**; sub-second required → **B2**. Default to B1.
* Where history and labels come from (Q3): a historical Delta table, the topic's retained data, or keep the synthetic history.
* Whether the burst demo may produce to the topic (Q4), and with which credentials.
* Network: confirm serverless compute can reach the brokers (public endpoint or private connectivity). Pipelines and Feature Views Streams run on serverless.

Before editing, test connectivity: a short batch read (`spark.read.format("kafka")...` or `read_kafka`) on serverless, showing a few decoded messages. Stop and report if it fails; don't edit files around an unreachable broker.

## 2. B1 (default): the pipeline reads Kafka into silver

Only bronze changes; Feature Views, training and serving stay as they are.

1. **`ingestion/src/pipeline/transactions.py`**: replace the Auto Loader bronze table with a Kafka read:
   ```python
   raw = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", spark.conf.get("kafka_bootstrap"))
          .option("subscribe", spark.conf.get("kafka_topic"))
          .option("startingOffsets", "latest")
          # auth options for the chosen method, see below
          .load())
   ```
   Decode `value` with `from_json` (or `from_avro` / `from_protobuf`), keep `topic`, `partition`, `offset` and the Kafka `timestamp` for lineage, and `current_timestamp()` as `_ingested_at`. Keep `LOW_LATENCY`. In `live_stream`, map to the contract columns and drop undecodable rows into a quarantine instead of `_rescued_data`.
   * **SASL/SCRAM or PLAIN:** `kafka.security.protocol=SASL_SSL`, `kafka.sasl.mechanism`, and `kafka.sasl.jaas.config` with the password read from a secret scope (`dbutils.secrets.get`), never inline.
   * **MSK IAM:** `databricks.serviceCredential=<credential>`, and none of the `kafka.sasl.*` / `kafka.security.protocol` options.
   * **mTLS:** keystore and truststore on a Volume, passwords from a secret scope.
2. **`ingestion/resources/txn_pipeline.pipeline.yml`**: replace `landing_path` with `kafka_bootstrap`, `kafka_topic` and auth settings (secret scope name, credential name); keep `history_table`.
3. **History** (`setup/src/create_history.py`): build `transactions_history` from the customer's historical table (mapped to the contract), or keep the synthetic history if the user says so. Training needs ~90 days with labels.
4. **`setup/src/start_feed.py`**: remove the generator start; keep the wait for history rows.
5. **Generator, Volume, burst, sync check, variables, notebooks**: same as Path A steps 5–8 in `skills/rtml-source-databricks-table/SKILL.md`, except the burst and sync check *produce to the topic* (with a producer client and its own credentials) instead of writing a file, if the user allowed it.

## 3. B2: Feature Views Stream (StreamSource, sub-second)

Bigger change. The Stream runs its own managed ingestion pipeline into an ingestion Delta table, which training reads. Show the user the trade-off before starting: every feature definition and the training input change.

1. **UC connection** (ask an admin if the user lacks CREATE CONNECTION):
   ```sql
   CREATE CONNECTION IF NOT EXISTS `rtml-kafka` TYPE KAFKA
   OPTIONS (bootstrap_servers '<servers>', sasl_mechanism 'SCRAM-SHA-512', user '<user>', password '<password>');
   -- or, for MSK IAM: OPTIONS (bootstrap_servers '<servers>', credential '<service_credential>')
   ```
   Grant `USE CONNECTION` (and `ACCESS` on the service credential, for IAM) to the job's run-as identity.
2. **`rtml/src/setup_features.py`**: create the Stream once (reuse it if it exists), then define the streaming features on a `StreamSource`:
   * `create_stream(name="<catalog>.<schema>.<stream>", source_config=KafkaStreamConfig(subscription_mode=KafkaSubscriptionMode(subscribe="<topic>")), connection_config=StreamConnectionConfig(uc_connection_name="rtml-kafka"), schema_config=DirectSchemas(payload_schema=SchemaConfig(json_schema=...)), ingestion_config=IngestionConfig(ingestion_destination=IngestionDestination(delta_table_name="<catalog>.<schema>.transactions_ingestion"), backfill_source=StreamBackfillSource(delta_table_name="<catalog>.<schema>.transactions_history")))`.
   * Feature columns are prefixed: `entity=["value.customer_id"]`, `timeseries_column="value.transaction_timestamp"`, `Sum(input="value.transaction_amount")`. Use the real field names from the message.
   * For Avro/Protobuf with Confluent Schema Registry, add the registry options to the connection instead of an inline schema.
3. **Backfill / history**: the backfill table needs a `stream_record_timestamp` TIMESTAMP (UTC) column and must overlap the live stream by at least an hour, or the merge waits (up to 2 days). Update `create_history.py` to add that column.
4. **`rtml/src/train_and_register.py`**: build the labeled DataFrame from the ingestion table (plus labels) instead of `transactions_silver`. Keep the batch features on their current source, or move them too; ask.
5. **`setup/src/start_feed.py`**: wait for the Stream's ingestion table to get its first write (a few minutes) instead of silver history rows.
6. The silver pipeline is no longer needed for the streaming features. Keep it only if the batch features or the app still read silver.
7. Burst, sync check, notebooks, app copy: as in B1. The app's lag chart reads Lakebase `commit_time - event_time`, so it still works; update the red disclaimer text to say this path targets sub-second.

## 4. Validate

* Connectivity test from step 1 succeeds on serverless.
* `databricks bundle validate --strict` passes.
* B1: `transactions_silver` gets `stream` rows within seconds of producing a test message; change data feed is on.
* B2: the ingestion table has rows with `record_source` stream and backfill; `list_materialized_features` shows the streaming features; online values move after a test message.
* `smoke_test` passes (or its write-based check is skipped by design), and the app shows upserts.

## Gotchas

* Start from `latest` unless the user explicitly wants to replay the topic; replaying can flood the online store and the change feed.
* B1 freshness is still tens of seconds; only B2 is documented at p99 ~200 ms. Keep the README/app disclaimers accurate for the chosen path.
* Kafka credentials in plain text in any file is a hard stop: move them to a secret scope or connection.

Docs: [Connect to Kafka](https://docs.databricks.com/aws/en/connect/streaming/kafka/index/), [Kafka authentication](https://docs.databricks.com/aws/en/connect/streaming/kafka/authentication/), [Kafka with pipelines](https://docs.databricks.com/aws/en/connect/streaming/kafka/faq/), [Set up a Stream](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams/), [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/), [Unity Catalog connections](https://docs.databricks.com/aws/en/connect/uc-connections/), [Lakeflow Connect streaming](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/streaming-overview/).
