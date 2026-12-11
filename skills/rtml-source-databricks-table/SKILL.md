---
name: rtml-source-databricks-table
description: Re-point the RTML fraud workshop's upstream from the synthetic file feed to transactions that already live in a Unity Catalog Delta table (Path A of docs/CUSTOMIZE_DATA_SOURCE.md). Read this skill when the user wants the workshop to use an existing Databricks table, view, or Zerobus-fed table as its data source.
---

# RTML workshop: use data already in Databricks (Path A)

The goal is to produce the **silver contract** in `docs/CUSTOMIZE_DATA_SOURCE.md` section 2 from the customer's table, so Feature Views, training, serving and the app keep working unchanged. Read that file first; it is the source of truth for column names, types and the list of files to touch.

## 0. Start from the app's saved config

The live monitor app's **Customize** tab validates the config values against the workspace and saves them to `/Volumes/<catalog>/<schema>/landing/_customize/source_config.json` (default `main.rtml_workshop`). Read it first (`readAssetById` with assetType `file` and the full path):

* `path` must be `A`; if it isn't, stop and point the user to the matching skill.
* Use `values` as the answers to step 1. Mapping keys are `map_<contract column>`.
* `checks` lists what the app verified: trust `ok`; confirm each `warn` with the user; a `fail` can't be in a saved file, but re-check anything older than a day (`validated_at`).
* No file: ask the user to fill the Customize tab, or collect the values below by hand.

## 1. Collect inputs (ask only for what's missing)

* Source table, fully qualified. Confirm it exists and that the user has SELECT on it (`readTable`, or `DESCRIBE TABLE`).
* Column mapping to the contract: `transaction_id`, `customer_id`, `transaction_timestamp`, `transaction_amount`, `is_online`, `is_fraud` (required); `merchant_id`, `merchant_category`, `country_code` (optional, NULL if absent).
* Label source (Q3): a column on the table, a separate table joined on `transaction_id`, or none.
* History window for training (default 90 days).
* Whether a live demo burst may write to the source (Q4). Default: no, it's customer data.

Inspect the source before proposing anything: row count, min/max event time, nulls in the key columns, whether `customer_id` values repeat (they must, or windows are empty), and whether new rows are still arriving.

## 2. Choose the variant

* **A1 (default): stream the source into silver.** The ingestion pipeline reads the source with `spark.readStream.table(...)` and maps columns into `transactions_silver`. Works for any append-only Delta source and keeps every downstream name.
* **A2: Feature Views read the source directly.** Only if the source is an append-only Delta table (not a view), already uses the contract's column names, and the user can set `delta.enableChangeDataFeed = true` on it. A2 changes `setup_features.py`, `train_and_register.py` and the app's links. Propose A1 unless the user asks for A2.

## 3. Plan, show, then edit

Show the user the file-by-file plan (use the table in section 4 of the core doc, column "A") and wait for approval before editing. Then for A1:

1. **`ingestion/src/pipeline/transactions.py`**
   * Replace the Auto Loader bronze table with a streaming read of the source: `spark.readStream.table(SOURCE_TABLE)` where `SOURCE_TABLE = spark.conf.get("source_table")`. If the source is not strictly append-only, add `.option("skipChangeCommits", "true")` and tell the user why.
   * In `live_stream`, map and cast to the contract columns, set `record_source = 'stream'` and `ingested_at = current_timestamp()`. Filter to rows newer than the history cutoff so history and live don't overlap.
   * Keep `history_backfill`, reading the history table built in step 3.
   * Keep the silver expectations and `delta.enableChangeDataFeed = true`.
2. **`ingestion/resources/txn_pipeline.pipeline.yml`**: replace `landing_path` with `source_table: ${var.source_table}`; keep `history_table`.
3. **`setup/src/create_history.py`**: instead of generating synthetic rows, `CREATE OR REPLACE TABLE transactions_history AS SELECT <mapped columns> FROM <source> WHERE <event time> >= current_timestamp() - INTERVAL <window> DAYS`, joining labels if they're in a separate table. Keep the "already exists with data: keep it" guard.
4. **`setup/src/start_feed.py`**: remove the generator start (step 3 of that script) and the `--generator_job_id` argument; keep the wait for `record_source = 'history'` rows.
5. **Generator and Volume**: remove `ingestion/resources/txn_generator.job.yml` and `ingestion/resources/landing.volume.yml` from the bundle, plus the matching variables and task parameters in `databricks.yml` and `setup/resources/setup_all.job.yml`. Ask before deleting files; offer to keep them for a separate demo target instead.
6. **Burst and sync check** (`app/server.py` `/api/burst`, `rtml/src/smoke_test.py`, `rtml/tools/sync_check.py`): if the user allowed writes, insert the burst rows into the source table instead of uploading a file; otherwise hide the burst button and drop the write-based sync check from the smoke test, keeping the scoring part. Remove the Volume app resource from `app/deploy_app.py` if the Volume is gone.
7. **Variables**: add `source_table` (and `label_table` if used) to the root `databricks.yml` and `ingestion/databricks.yml`.
8. **Notebooks and docs**: update `00_Config.py` (`LANDING_PATH`, add `SOURCE_TABLE`), the S3 "files are landing" check and `publish()` in `01_Workshop_Step_by_Step.py`, the README data-flow text, and the app's Upstream tab copy.

Don't change Feature View definitions, training or serving in A1.

## 4. Validate

Run these and report the results:

* `databricks bundle validate --strict` passes.
* After deploy and `rtml_setup_all`: `transactions_silver` has both `history` and `stream` rows, `SHOW TBLPROPERTIES` shows `delta.enableChangeDataFeed = true`, and the contract columns have the right types.
* `pct_rows_with_txn_count_10m` (the training check in Lab 3) is well above 0.
* `smoke_test` passes, or its sync check is skipped by design.
* The app's live tab shows upserts for real customers.

## Gotchas

* Streaming materialization starts at the latest table version: rolling windows fill only from new events. Warn the user if the source receives few events.
* Deletes in the source are not retracted from aggregates; full-refreshing the pipeline re-emits history into the change feed.
* Keep the red latency disclaimers: this path is still tens of seconds.

Docs: [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/), [Feature Views API reference](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views-api-reference/), [streaming tables](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables/), [change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/), [Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-overview/).
