# Workshop reference

Details moved out of the main [README](../README.md).

## App walkthrough and model comparison

The app opens on **Overview / architecture**, with clickable steps:

1. **Upstream data** — how the generator, [Volume](https://docs.databricks.com/aws/en/volumes/index/), [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/) and [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/index/) produce [bronze/silver](https://docs.databricks.com/aws/en/lakehouse/medallion/); links to the deployed job, pipeline and tables. Kafka/MSK, Kinesis, managed streaming connectors and Zerobus are explained as alternatives, not deployed dependencies.
2. **Feature engineering** — 5 daily-slide batch features (7/30-day counts, 30-day amount average/max/std), 13 streaming rolling features, and 2 common request fields.
3. **Train & deploy** — one [MLflow](https://docs.databricks.com/aws/en/mlflow/experiments/) parent run with two child runs: `offline_only` and `online_plus_offline`. Same rows, stratified 80/20 split, seed 42 and XGBoost recipe. Compare ROC-AUC, average precision (PR-AUC), precision/recall among exactly the top 0.5% of test scores (rounded up). Each run records the same test-ID hash. Models are refitted on all rows after holdout evaluation; displayed metrics are pre-refit.
4. **Inference / live monitor** — the existing charts, simulator and burst action.

Both variants use request amount/channel plus the same batch features. Only the combined model adds streaming features. "Offline-only" describes the feature set, not the training compute or serving storage: batch values are persisted offline and copied to Lakebase, while streaming features materialize online and are reconstructed from silver for training. The registered [model aliases](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/index/) are `baseline` and `champion` (combined). The serving task explicitly verifies the champion's feature-set tag before deployment.

The app reads a deploy-time snapshot of the paired runs and metrics. Until the updated training job runs, it shows **no paired comparison**, not invented uplift. Synthetic data and the random split make this a demonstration, not a production validation; production needs a time-based holdout and real delayed labels.

The updated comparison is implemented in the root/`rtml` bundle scripts; the notebook's original Lab 4 bundle-generation exercise remains a separate legacy single-model exercise.

## Updating an existing deployment

Deploy the root bundle to upload the new source and parameters. Then run `rtml_setup_all` with only `features_train_serve+`: feature setup, both training variants, serving and smoke test, followed by app redeployment. Skip history creation and feed setup when they already exist. The feature-inspection endpoint remains streaming-only so the existing monitor is preserved; the model endpoint retrieves both feature families through model lineage. Allow batch materialization to finish before judging serving readiness. Keep the existing continuous ingestion feed running.

## Configuration reference

Everything is a widget of `00_Config`. Change a value there, re-run `00_Config`, and re-run the cell that uses it.

| Widget | Default | What it controls |
|---|---|---|
| `catalog` | the `catalog` in the root `databricks.yml` | Catalog for everything the workshop creates. Set it in `databricks.yml` so the notebooks and the bundle match. Use an existing one if you can't create catalogs |
| `schema` | `rtml_workshop` | Schema with the history, bronze/silver tables, Feature Views and model |
| `resource_suffix` | your user name | Added to workspace-level names (store, endpoints, job, pipeline, app) so several people can share a workspace |
| `online_store_name` | `rtml-<suffix>-store` | Lakebase online store. Put an existing store's name to reuse it |
| `generator_minutes` | `120` | How long the generator keeps writing files, then it stops by itself |
| `generator_interval_s` | `1` | Seconds between files |
| `generator_txns_per_file` | `4` | Average transactions per file |
| `generator_variation_pct` | `40` | Each file has between −40% and +40% of that number, at random |
| `git_folder` | `/Workspace/Users/<you>/rtml-realtime-ml` | Lab 4/6: your Git folder for the CI/CD repo |
| `prod_endpoint` | `rtml-fraud-prod` | Lab 6: production endpoint name |

The 13 **[Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/)** are the `STREAM_FEATURES` dictionary in `00_Config` (name → aggregation, column, rolling window). Add or change a line and every lab follows; the notebook also prints the equivalent `BUNDLE_VAR_stream_features` for the CLI bundles.

## The setup job, task by task

`rtml_setup_all` runs, in order (every task is re-runnable):

| Task | What it does |
|---|---|
| `create_history` | Creates `transactions_history` (Step 2a) unless it already has data |
| `start_feed` | Starts the continuous SDP if it isn't running, waits for the silver backfill, starts one generator run |
| `features_train_serve` | Runs the `rtml_fraud` job: online store, Feature Views, training, serving endpoints, smoke test |
| `deploy_app` | Runs `app/deploy_app.py`: deploys the live monitor app and grants it read access to the online tables |

## Using the CLI instead of the workspace UI

One-go setup with the master bundle, from the repo root (web terminal or your machine):

```bash
databricks bundle validate --strict
databricks bundle deploy                  # schema, landing Volume, generator Job, continuous SDP, model Job, setup Job
databricks bundle run rtml_setup_all      # ~15-20 min, prints the app URL at the end
```

Override any variable with `--var`, e.g. `databricks bundle deploy --var catalog=my_catalog`.

Or the sub-bundles one at a time. `00_Config` prints a block of `export` lines (its last cell); `config.env.example` has the same list with placeholders. With those set:

```bash
# 1. The feed: Volume + generator Job + continuous SDP. Needs <catalog>.<schema>.transactions_history (Step 2a of the notebook creates it).
cd ingestion && databricks bundle validate --strict && databricks bundle deploy
databricks bundle run txn_generator --no-wait                        # runs generator_minutes (2 h by default)
databricks bundle run txn_generator --no-wait --params duration_minutes=10   # or a short run

# 2. Online store, Feature Views, training, serving, smoke test: Labs 1 to 3 and 5 as one job
cd ../rtml && databricks bundle deploy && databricks bundle run rtml_fraud

# 3. The live monitor app
cd .. && python app/deploy_app.py        # reads APP_NAME, ONLINE_STORE_NAME and the BUNDLE_VAR_* values
```

`python rtml/tools/sync_check.py <catalog> <schema> <feature_endpoint>` drops a file for a brand-new customer and times how long the feature endpoint takes to show it.

## How fresh is the data?

> [!CAUTION]
> **Workshop latency, not production latency.** The seconds below come from the Kafka-free path this workshop uses: files, [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/), a [pipeline](https://docs.databricks.com/aws/en/ldp/index/), then the Delta [change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/) read by micro-batch materialization. Real event streams are much faster: Feature Views on a Kafka `StreamSource` deliver a [p99 end-to-end latency of about 200 milliseconds](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/).

A Delta table feeding the Feature Views runs in continuous micro-batch mode: about **9 seconds** from an event to the Lakebase row, and about **12 seconds** to the value in the endpoint (measured with the defaults). Where the time goes:

| Hop | p50 | p95 |
|---|---|---|
| Event → file written (generator) | 0.5 s | ~1 s |
| File → silver (Auto Loader + SDP, 1 s trigger) | 1.9 s | 2.5 s |
| Event → silver | 2.5 s | 3.0 s |
| Event → Lakebase commit | 8.8 s | 11.4 s |

The last ~6 s is the Feature Views' managed materialization pipeline, which starts a micro-batch every ~5 s (not tunable). Need sub-second? Swap the Delta source for a Kafka `StreamSource` (real-time mode, p99 ~200 ms). Details and how to measure: [ARCHITECTURE.md](ARCHITECTURE.md).
