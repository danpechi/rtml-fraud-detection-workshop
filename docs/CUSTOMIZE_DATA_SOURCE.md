# Customize the workshop: choose your upstream data source

The workshop ships with **synthetic data** (a generator job writes JSON files into a Volume). To run it on a customer's own data, you swap the **upstream** part and keep everything downstream (Feature Views, training, serving, app). This page is a *garden of forking paths*: answer the questions, follow your branch, collect the config values, then hand the change to the matching Genie Code skill.

| Path | Use when | Skill that applies the change |
|---|---|---|
| **A. Data already in Databricks** | Transactions already land in a Unity Catalog Delta table | [`skills/rtml-source-databricks-table`](../skills/rtml-source-databricks-table/SKILL.md) |
| **B. External Kafka** (Confluent, Amazon MSK, self-managed) | Events are on Kafka topics | [`skills/rtml-source-kafka`](../skills/rtml-source-kafka/SKILL.md) |
| **C. External Kinesis** | Events are on Amazon Kinesis Data Streams | [`skills/rtml-source-kinesis`](../skills/rtml-source-kinesis/SKILL.md) |
| **Default: synthetic** | Demo or enablement, no customer data | Nothing to change |

> [!CAUTION]
> **Latency depends on the path.** The synthetic default and paths A, B1 and C1 feed Feature Views from a Delta table, which [the docs put at "tens of seconds"](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/) of freshness. Only a Feature View on a `StreamSource` (path B2, Kafka) is documented at **p99 ~200 ms**. The docs give no latency figure for Kinesis Streams (C2).

---

## 1. The decision tree

```
Q1  Where do the transactions live today?
 ├─ In a Unity Catalog Delta table ............................. Path A
 ├─ On Kafka topics (Confluent, MSK, self-managed) ............. Q2 ─┬─ seconds are fine ── B1  pipeline reads Kafka into silver
 │                                                                  └─ need sub-second ── B2  Feature Views Stream (StreamSource)
 ├─ On Amazon Kinesis Data Streams ............................. Q2 ─┬─ seconds are fine ── C1  pipeline reads Kinesis into silver
 │                                                                  └─ want the managed Stream ── C2  Feature Views Stream (Kinesis)
 ├─ Producers can push directly, no message bus ................ Zerobus Ingest into a Delta table, then Path A
 └─ Nowhere yet (demo) ......................................... keep the synthetic default

Q3  Where do the fraud labels come from?
 ├─ A column on the same events ................................ map it to is_fraud
 ├─ A separate table (chargebacks, case outcomes) .............. join on transaction_id when training
 └─ No labels yet .............................................. keep the synthetic history for training, or stop at features

Q4  How do you want to demo a fraud burst live?
 ├─ Produce to the customer's topic / stream / table ........... point the app's burst button and the smoke test at it
 └─ Can't write to production data ............................. disable the burst button and the write-based sync check
```

**Q2 in one line:** paths B1/C1 change only the bronze layer of the ingestion pipeline and keep the downstream code as is. B2/C2 replace the Feature Views' source, so training, backfill and feature definitions change too. Start with B1/C1 unless sub-second freshness is a requirement.

Other documented options, out of scope for the skills: [Lakeflow Connect managed Kafka ingestion](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/streaming-overview/) (Beta), [Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-overview/), and [Iceberg v3 sources](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/).

---

## 2. The contract: what everything downstream expects

Keep this contract and the rest of the workshop works unchanged. Every path below is just a way to produce it.

**Table:** `<catalog>.<schema>.transactions_silver` ([silver layer](https://docs.databricks.com/aws/en/lakehouse/medallion/)), with [change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/) on (`delta.enableChangeDataFeed = true`). The streaming Feature Views fail to start without it.

| Column | Type | Used by | Notes |
|---|---|---|---|
| `transaction_id` | STRING | training (must be unique) | Map the source's event or transaction ID |
| `customer_id` | STRING | every feature (the entity key), serving lookup | The key the endpoint is called with |
| `transaction_timestamp` | TIMESTAMP | every feature (time series column), point-in-time training | Event time, not ingestion time |
| `transaction_amount` | DOUBLE | amount features, request field | Must be > 0 (pipeline expectation) |
| `is_online` | BOOLEAN | request field (cast to INT in training) | Derive from channel if needed |
| `is_fraud` | INT | training label | 0/1. See Q3 if labels live elsewhere |
| `merchant_id`, `merchant_category`, `country_code` | STRING | carried, not used by the current features | Fill with NULL if absent |
| `record_source` | STRING | `start_feed` waits for `'history'` rows; notebook checks | `'history'` for backfill, `'stream'` for live |
| `ingested_at` | TIMESTAMP | lag measurement (notebook Lab 5c) | Set when the row reaches silver |

Also expected:

* **History for training.** About 90 days, so the 7- and 30-day batch features and the model have data. Today `transactions_history` provides it and the pipeline copies it into silver once (`history_backfill` flow).
* **Live events keep arriving.** Otherwise the streaming features stay empty. Streaming materialization [starts from the latest table version](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views-api-reference/), so only new events fill the rolling windows.
* **Append-only.** Don't delete or full-refresh silver once materialization runs: deletes are not retracted from aggregates, and a full refresh re-emits the history into the change feed.

---

## 3. Config values to collect, per path

Collect these before invoking a skill. The skill asks for anything missing.

### Path A: data already in Databricks

| Value | Example | Notes |
|---|---|---|
| Source table | `prod.payments.card_txns` | Must be in Unity Catalog; you need SELECT on it |
| Column mapping | `cust_no → customer_id`, `event_ts → transaction_timestamp`, ... | One row per contract column |
| Label source | column `is_chargeback`, or table `prod.risk.chargebacks` | See Q3 |
| History window | 90 days | Rows before "now" that seed training |
| Is the source append-only with CDF on? | yes / no | If yes, Feature Views can read it directly; otherwise stream it into silver (the skill's default) |

### Path B: external Kafka

| Value | Example | Notes |
|---|---|---|
| Bootstrap servers | `b-1.msk.example:9098` | |
| Topic(s) | `card-transactions` | `subscribe`, `subscribePattern` or `assign` |
| Auth method | SASL/SCRAM, SASL/PLAIN, MSK IAM, mTLS | [Kafka authentication](https://docs.databricks.com/aws/en/connect/streaming/kafka/authentication/) |
| Where the credentials live | secret scope `rtml-kafka` (B1), or a UC connection of type `KAFKA` (B2) | Never inline passwords |
| Message format | JSON, Avro or Protobuf (+ schema registry URL) | Schema registry for B2: Confluent only, Avro/Protobuf only |
| Field mapping | `value.cust → customer_id`, ... | |
| Starting position | `latest` | Use `earliest` only if the retained topic is the history |
| Network path from serverless | public endpoint or private connectivity | [Serverless private connectivity to MSK](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams/) |
| Freshness need (Q2) | seconds → B1, sub-second → B2 | |
| Can we produce test events? | yes (topic + credentials) / no | Drives the burst button and the smoke test |

### Path C: external Kinesis

| Value | Example | Notes |
|---|---|---|
| Stream name or ARN | `card-transactions` | `streamName` or `streamARN`, not both |
| AWS region | `us-west-2` | Stored on the connection |
| Service credential | `rtml-kinesis-cred` | IAM role with `ListShards`, `GetRecords`, `GetShardIterator` |
| UC connection | `rtml-kinesis` (type `KINESIS`) | [Kinesis authentication](https://docs.databricks.com/aws/en/connect/streaming/kinesis/authentication/) |
| Record format + field mapping | JSON, `data.cust → customer_id` | |
| Starting position | `latest` | |
| Consumer mode | `polling` (default) or `efo` | EFO is recommended for lowest latency |
| Freshness need (Q2) | C1 or C2 | |
| Can we produce test records? | yes / no | Drives the burst button and the smoke test |

---

## 4. What each path touches

These are the places that assume the synthetic file feed. The skills edit them; this table lets you review the change.

| File | Synthetic default | A | B1 / C1 | B2 / C2 |
|---|---|---|---|---|
| `ingestion/src/pipeline/transactions.py` | Auto Loader over the Volume → bronze → silver | stream the source table into silver | bronze reads Kafka / Kinesis | not needed for features (the Stream ingests); keep only if silver is still wanted |
| `ingestion/resources/txn_pipeline.pipeline.yml` | `landing_path`, `history_table` | source table | connection / topic / stream config | as above |
| `ingestion/resources/txn_generator.job.yml`, `ingestion/src/generator/` | writes files | remove or keep for demos | replace with a test producer, or remove | same |
| `ingestion/resources/landing.volume.yml` | landing Volume | remove | remove (keep if mTLS keystores live there) | same |
| `setup/src/create_history.py` | synthetic 90-day labeled history | build history from the source | build history from the topic's archive or a historical table | becomes the Stream's backfill table (needs `stream_record_timestamp`) |
| `setup/src/start_feed.py` | waits for history in silver, starts the generator | drop the generator start | drop the generator start | waits for the Stream's ingestion table instead |
| `rtml/src/setup_features.py` | `DeltaTableSource` on silver | unchanged | unchanged | `create_stream` + `StreamSource`, columns as `value.<field>` |
| `rtml/src/train_and_register.py` | labels from silver / history | unchanged unless labels live elsewhere | unchanged | label DataFrame from the ingestion table + labels |
| `rtml/src/smoke_test.py`, `rtml/tools/sync_check.py` | write a file to the Volume | write a row to the source, or skip | produce to the topic / stream, or skip | same |
| `app/server.py` (`/api/burst`), `app/deploy_app.py` | burst writes a file; Volume resource | same choice as the smoke test | same | same |
| `notebooks/00_Config.py`, `notebooks/01_Workshop_Step_by_Step.py` | `LANDING_PATH`, `publish()`, S3 check | update names and S3/S4 checks | same | same, plus Lab 2 feature definitions |
| `databricks.yml` (root) | `volume`, generator, pipeline variables | add the source variables | add connection / topic variables | same |

---

## 5. Using the skills

**Start in the app.** The live monitor's **5 · Customize for your data** tab walks through the decision tree, asks for this path's config values (names only, never secrets), and checks them against the workspace:

| Check | Run as |
|---|---|
| Source, label and history tables exist; mapped columns exist; change data feed; event-time type | the signed-in user (app user authorization, scopes `catalog.tables:read`, `catalog.connections:read`), else the app's service principal |
| UC connection exists, has the right type (`KAFKA` / `KINESIS`) and region | same |
| Service credential exists and is a `SERVICE` credential; secret scope and key names exist; mTLS files exist | the app's service principal ("can't verify" when it has no access) |
| Broker host:port format and a TCP connect from the app; Kinesis name/ARN and region format; AWS-only for Kinesis | the app |
| No value looks like a credential | the app |

When no check fails, **Save** writes `/Volumes/<catalog>/<schema>/landing/_customize/source_config.json` (the `_` folder is skipped by Auto Loader) and shows a ready-to-paste Genie Code prompt. Each skill reads that file first and asks only about warnings.

The three skills live in [`skills/`](../skills/). To make them available to Genie Code, copy each folder into your user skills folder, `/Workspace/Users/<you>/.assistant/skills/`. Then ask, for example:

* "Point the RTML workshop at `prod.payments.card_txns` (Path A)."
* "Switch the RTML workshop's upstream to our Kafka topic `card-transactions` on MSK with IAM auth (Path B1)."
* "Switch the RTML workshop to Kinesis stream `card-transactions` in us-west-2 with sub-second features (Path C2)."

Each skill collects the values from section 3, shows the planned file changes before editing, keeps the contract in section 2, and ends with a validation checklist.

---

## 6. Documentation

| Topic | Link |
|---|---|
| Feature Views (sources, freshness) | [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/) |
| Feature Views Streams (Kafka, Kinesis, backfill) | [Set up a Stream](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams/) |
| Streaming from a Delta table | [Feature Views API reference](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views-api-reference/) |
| Lakeflow pipelines | [Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/index/), [streaming tables](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables/) |
| Auto Loader (default path) | [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/) |
| Kafka | [Kafka with pipelines](https://docs.databricks.com/aws/en/connect/streaming/kafka/faq/), [Connect to Kafka](https://docs.databricks.com/aws/en/connect/streaming/kafka/index/), [Kafka authentication](https://docs.databricks.com/aws/en/connect/streaming/kafka/authentication/) |
| Kinesis | [Kinesis connector](https://docs.databricks.com/aws/en/connect/streaming/kinesis/index/), [Kinesis authentication](https://docs.databricks.com/aws/en/connect/streaming/kinesis/authentication/) |
| Managed streaming connectors | [Lakeflow Connect streaming](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/streaming-overview/) |
| Zerobus Ingest | [Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-overview/) |
| Change data feed | [Change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/) |
| UC connections | [Unity Catalog connections](https://docs.databricks.com/aws/en/connect/uc-connections/) |
