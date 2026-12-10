# Real-Time ML Workshop: fraud detection on Databricks, without Kafka

Build a real-time fraud-detection system end to end, in your own workspace (about 15–20 minutes with the one-click bundle setup, or about two hours following the guided labs): a file feed, a continuous
[pipeline](https://docs.databricks.com/aws/en/ldp/index/), streaming [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/), the [Lakebase online feature store](https://docs.databricks.com/aws/en/machine-learning/feature-store/online-feature-store/), a model served with [automatic feature lookup](https://docs.databricks.com/aws/en/machine-learning/feature-store/automatic-feature-lookup/),
and a live [Databricks App](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/index/) that shows the online store updating as new events arrive.

![Architecture: ingest (generator job, UC Volume, continuous pipeline, transactions_silver), features (Feature Views, Lakebase, training set, MLflow fraud model) and the model serving endpoint with automatic feature lookup, plus the live monitor app](docs/architecture.svg)

Everything runs inside Databricks. No Kafka, no cloud infrastructure, no network setup, no secrets.

> [!CAUTION]
> **The freshness you'll see here is seconds, not milliseconds, and that's a workshop artifact.** To avoid Kafka, events travel file → [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/) → pipeline → Delta [change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/) → micro-batch feature materialization, which adds up to roughly 10 seconds. With a real event stream, Feature Views on a Kafka `StreamSource` deliver a [p99 end-to-end latency of about 200 milliseconds](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/).

## Prerequisites

- A [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/securable-objects/) workspace with [serverless compute](https://docs.databricks.com/aws/en/compute/serverless/index/), permission to create a schema, and a catalog you can write to.
- [Lakebase / online feature store](https://docs.databricks.com/aws/en/machine-learning/feature-store/online-feature-store/) and [Model Serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/index/) enabled.
- [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/) and **Feature Store resources in bundles** (Private Preview) enabled in the workspace.
- Lab 6 only: a GitHub repo and the one-time CI/CD setup in [`cicd_starter/README.md`](cicd_starter/README.md).

## Setup: deploy everything with the bundle (workspace UI)

The repo root is a [Declarative Automation Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/index/) ([`databricks.yml`](databricks.yml)): one file that describes every job, pipeline and table the workshop needs. One deploy creates the resources; one [job](https://docs.databricks.com/aws/en/jobs/index/) run sets the whole system up.

1. **Clone the repo into the workspace.** *Workspace ▸ Create ▸ [Git folder](https://docs.databricks.com/aws/en/repos/index/)*, paste this repo's URL.
2. **Pick your catalog.** Open `databricks.yml` and, under `targets ▸ dev ▸ variables`, set `catalog:` to an existing catalog you can write to (default: `main`).
3. **Deploy.** With `databricks.yml` open, click the **Deployments** icon (rocket) in the [bundle editor](https://docs.databricks.com/aws/en/dev-tools/bundles/workspace-deploy/), choose the `dev` target, click **Deploy**, review, and confirm. This creates the schema, landing [Volume](https://docs.databricks.com/aws/en/volumes/index/), generator Job, continuous pipeline, model Job and setup Job.
4. **Run the setup.** In the **Bundle resources** pane, click the play icon next to **`rtml_setup_all`** (shown as `rtml-setup-all-<you>`). It takes about **15–20 minutes** (measured: ~18 min on a first run, ~15 min on a re-run; most of it is the `serve` step deploying the endpoint, ~8 min, and `train`, ~3 min):
   `create_history` → `start_feed` → `features_train_serve` (online store, Feature Views, training, serving, smoke test) → `deploy_app`.
5. **Open the app.** The `deploy_app` task prints the URL; it is also under *Compute ▸ Apps* as `rtml-monitor-<you>`.

Every task is re-runnable. To update an existing deployment, deploy again and, in the job run, repair or run from `features_train_serve`. Prefer the CLI? See [docs/REFERENCE.md](docs/REFERENCE.md#using-the-cli-instead-of-the-workspace-ui).

### Terms used in this workshop

| Term | What it means here | Docs |
|---|---|---|
| Bronze / silver | Layers of the medallion pattern. Bronze (`transactions_raw`) is the raw records as they landed; silver (`transactions_silver`) is cleaned, typed and validated, and is what features and training read. | [Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion/) |
| SDP / pipeline | Lakeflow Spark Declarative Pipelines: you declare the tables, the platform runs them incrementally. Here it runs continuously. | [Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/index/), [streaming tables](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables/) |
| Auto Loader | Picks up new files in the Volume incrementally. | [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/) |
| Change data feed (CDF) | Row-level change log of a Delta table. The streaming features read silver's change feed. | [Change data feed](https://docs.databricks.com/aws/en/tables/features/change-data-feed/) |
| Feature View | A governed feature definition (aggregation, column, window) over a source table, reused for training and serving. | [Feature Views](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/) |
| Online store / Lakebase | Low-latency copy of the latest feature values, one row per customer, stored in Lakebase (managed Postgres). | [Online feature stores](https://docs.databricks.com/aws/en/machine-learning/feature-store/online-feature-store/), [Lakebase](https://docs.databricks.com/aws/en/oltp/projects/index/) |
| Point-in-time join | Builds training rows from feature values *as they were* when each transaction happened, so no future data leaks in. | [Point-in-time joins](https://docs.databricks.com/aws/en/machine-learning/feature-store/time-series/) |
| Automatic feature lookup | The serving endpoint fetches the model's features from the online store by key; callers send only the customer ID and request fields. | [Automatic feature lookup](https://docs.databricks.com/aws/en/machine-learning/feature-store/automatic-feature-lookup/) |
| Feature serving endpoint | Returns raw feature values (no model); the app uses it to show live features. | [Serve feature tables](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-function-serving/) |
| `baseline` / `champion` | Unity Catalog model aliases: the offline-only model and the combined model that gets served. | [Model aliases](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/index/) |
| MLflow runs | Where training parameters, metrics and the model comparison are logged. | [MLflow experiments](https://docs.databricks.com/aws/en/mlflow/experiments/) |

### Whose names are these?

Workspace-level names are filled in from **the account that deploys**, via `${workspace.current_user.domain_friendly_name}` (for `jane.doe@acme.com` that is `jane-doe`): `rtml-setup-all-<you>`, `rtml-fraud-<you>`, `rtml-features-<you>`, `rtml-<you>-store`, `rtml-monitor-<you>`, and so on. Several attendees can deploy into one workspace without clashing.

The **catalog and schema are not per-user** (`main.rtml_workshop` by default). If attendees share a catalog, give each one their own `schema:` under `targets ▸ dev ▸ variables`, and set the same value in the `schema` widget of `notebooks/00_Config`.

## Or: follow the guided labs

The notebooks build the same system step by step.

1. In the notebook's **Environment** panel, set base environment `ML v6` and add `databricks-feature-engineering` and `databricks-sdk>=0.81.0`, then **Apply**.
2. Run `notebooks/00_Config` (it reads the catalog from `databricks.yml`, checks your environment, and prints what it will create). See [serverless notebooks](https://docs.databricks.com/aws/en/compute/serverless/index/) for the Environment panel.
3. Follow `notebooks/01_Workshop_Step_by_Step` from the top.

| Lab | You build | Time |
|---|---|---|
| 0 | Load the configuration | 2 min |
| 1 | Start the Lakebase online store (runs in the background) | 5 min |
| 2 | The labeled history, the feed (generator Job + continuous SDP), 13 streaming Feature Views, streaming materialization | 20 min |
| 3 | Compare offline-only vs combined features in [MLflow](https://docs.databricks.com/aws/en/mlflow/experiments/); register the combined champion and start [serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/index/) | 15–25 min |
| 4 | Package it all as a Declarative Automation Bundle and deploy to dev | 20 min |
| 5 | Score transactions, drop a card-testing burst, measure lag, deploy the live monitor app | 30 min |
| 6 *(optional)* | Ship to production with one pull request | 15 min |
| Cleanup | Delete everything | 5 min |

App walkthrough, model comparison details, the configuration reference and measured latency: [docs/REFERENCE.md](docs/REFERENCE.md).

## What's in the repo

| Path | What it is |
|---|---|
| [`databricks.yml`](databricks.yml) + [`setup/`](setup/) | **The master bundle**: includes `ingestion/` and `rtml/`, plus the schema and the `rtml_setup_all` orchestration job |
| [`notebooks/00_Config.py`](notebooks/00_Config.py) | All variables of the workshop as widgets, derived names, the list of Feature Views, and preflight checks |
| [`notebooks/01_Workshop_Step_by_Step.py`](notebooks/01_Workshop_Step_by_Step.py) | The guided workshop: Labs 0 to 6 and Cleanup, each with goal, time, success check and troubleshooting |
| [`ingestion/`](ingestion/) | Bundle: landing Volume, the **generator Job** and the **continuous [SDP](https://docs.databricks.com/aws/en/ldp/index/)** (the feed) |
| [`rtml/`](rtml/) | Bundle: Labs 1 to 3 and 5 as one automated job (store, Feature Views, training, serving, smoke test) |
| [`app/`](app/) | The **live monitor** [Databricks App](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/index/) and `deploy_app.py` |
| [`cicd_starter/`](cicd_starter/) | Optional: GitHub repo starter with plan-on-PR and deploy-on-merge workflows (Lab 6) |
| [`config.env.example`](config.env.example) | The same variables as shell exports, for the CLI path |
| [`docs/`](docs/) | [Reference](docs/REFERENCE.md), [architecture and measured latency](docs/ARCHITECTURE.md), [troubleshooting](docs/TROUBLESHOOTING.md) |

## Cost and cleanup

These bill while they exist: the **continuous SDP**, the Feature Views' **streaming pipeline**, the **serving endpoints** (scale to zero) and the **app**. The generator stops by itself. When you finish, do it the same day:

1. Run the notebook's **Cleanup** cell (uncomment it first). It deletes what the setup job created at run time: online store, Feature Views, serving endpoints and app. Keep the online store if you share it.
2. Destroy the bundle: in the **Deployments** pane click **Destroy**, or run `databricks bundle destroy` from the repo root (and in `ingestion/` / `rtml/` if you deployed those separately). This removes the schema, Volume, jobs and pipeline.

## Troubleshooting

See [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md). The most common: an old serverless environment (set ML v6 and the two dependencies), no rows in the live feed (the generator's run ended, re-run S2), or an empty online table (give the streaming materialization a minute after Step 2c).

## Credits

The structure of the labs, the Feature Views and the CI/CD starter follow Databricks Field Engineering's `rtml-workshop`, which uses Kafka. This version replaces the Kafka cluster with the file feed, runs the Lakebase sync continuously, and adds the lag measurements, the monitor app and the configuration notebook.
