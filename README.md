# Real-Time ML Workshop: fraud detection on Databricks, without Kafka

Build a real-time fraud-detection system end to end, in your own workspace, in about two hours: a file feed, a continuous
pipeline, streaming Feature Views, the Lakebase online feature store, a model served with automatic feature lookup,
and a live app that shows the online store updating second by second.

```
generator Job ──a JSON file / second──▶ UC Volume ──Auto Loader──▶ continuous SDP ──▶ transactions_silver
(one run, loop inside,                   (landing)                  (bronze → silver)   (history + live, change feed on)
 stops by itself)                                                                              │
                                                                                               ▼
   fraud model ◀── training set (point in time) ◀── 13 streaming Feature Views ──▶ Lakebase online store
       │                                                                                  │
       └────────────▶ Model Serving endpoint ◀── automatic feature lookup ◀──────────────┘
                                   ▲
                       live monitor app (charts Lakebase updates, scores transactions)
```

Everything runs inside Databricks. No Kafka, no cloud infrastructure, no network setup, no secrets.

## App walkthrough and model comparison

The app opens on **Overview / architecture**, with clickable steps:

1. **Upstream data** — how the generator, Volume, Auto Loader and Lakeflow Spark Declarative Pipelines produce bronze/silver; links to the deployed job, pipeline and tables. Kafka/MSK, Kinesis, managed streaming connectors and Zerobus are explained as alternatives, not deployed dependencies.
2. **Feature engineering** — 5 daily-slide batch features (7/30-day counts, 30-day amount average/max/std), 13 streaming rolling features, and 2 common request fields.
3. **Train & deploy** — one MLflow parent run with two child runs: `offline_only` and `online_plus_offline`. Same rows, stratified 80/20 split, seed 42 and XGBoost recipe. Compare ROC-AUC, average precision (PR-AUC), precision/recall among exactly the top 0.5% of test scores (rounded up). Each run records the same test-ID hash. Models are refitted on all rows after holdout evaluation; displayed metrics are pre-refit.
4. **Inference / live monitor** — the existing charts, simulator and burst action.

Both variants use request amount/channel plus the same batch features. Only the combined model adds streaming features. “Offline-only” describes the feature set, not the training compute or serving storage: batch values are persisted offline and copied to Lakebase, while streaming features materialize online and are reconstructed from silver for training. The registered model aliases are `baseline` and `champion` (combined). The serving task explicitly verifies the champion's feature-set tag before deployment.

The app reads a deploy-time snapshot of the paired runs and metrics. Until the updated training job runs, it shows **no paired comparison**, not invented uplift. Synthetic data and the random split make this a demonstration, not a production validation; production needs a time-based holdout and real delayed labels.

### Updating an existing deployment

Deploy the root bundle to upload the new source and parameters. Then run `rtml_setup_all` with only `features_train_serve+`: feature setup, both training variants, serving and smoke test, followed by app redeployment. Skip history creation and feed setup when they already exist. The feature-inspection endpoint remains streaming-only so the existing monitor is preserved; the model endpoint retrieves both feature families through model lineage. Allow batch materialization to finish before judging serving readiness. Keep the existing continuous ingestion feed running.

The updated comparison is implemented in the root/`rtml` bundle scripts; the notebook's original Lab 4 bundle-generation exercise remains a separate legacy single-model exercise.

## What's in the repo

| Path | What it is |
|---|---|
| [`notebooks/00_Config.py`](notebooks/00_Config.py) | **Start here.** All variables of the workshop as widgets, derived names, the list of Feature Views, and preflight checks |
| [`notebooks/01_Workshop_Step_by_Step.py`](notebooks/01_Workshop_Step_by_Step.py) | The guided workshop: Labs 0 to 6 and Cleanup, each with goal, time, success check and troubleshooting |
| [`ingestion/`](ingestion/) | Bundle: landing Volume, the **generator Job** and the **continuous SDP** (the feed) |
| [`rtml/`](rtml/) | Bundle: Labs 1 to 3 and 5 as one automated job (store, Feature Views, training, serving, smoke test) |
| [`app/`](app/) | The **live monitor** Databricks App and `deploy_app.py` |
| [`cicd_starter/`](cicd_starter/) | Optional: GitHub repo starter with plan-on-PR and deploy-on-merge workflows (Lab 6) |
| [`config.env.example`](config.env.example) | The same variables as shell exports, for the CLI path |
| [`docs/`](docs/) | [Architecture and measured latency](docs/ARCHITECTURE.md), [troubleshooting](docs/TROUBLESHOOTING.md) |

## Prerequisites

- A Unity Catalog workspace with **serverless** compute, permission to create a schema, and a catalog you can write to (or permission to create one).
- **Lakebase / online feature store** and **Model Serving** enabled.
- **Feature Views** and **Feature Store resources in bundles** (Private Preview) enabled in the workspace.
- **Databricks CLI 1.24.0 or above** (the web terminal or your machine). Check with `databricks --version`.
- Lab 6 only: a GitHub repo and the one-time CI/CD setup described in [`cicd_starter/README.md`](cicd_starter/README.md).

## Quick start (guided, in the workspace)

1. **Get the repo into the workspace.** *Workspace ▸ Create ▸ Git folder*, and paste this repo's URL. (Or clone it and import the whole folder: the notebooks read `ingestion/`, `app/` and `cicd_starter/`.)
2. **Set up the serverless environment**, once, in the notebook's **Environment** panel (⚙️ on the right):
   - **Base environment:** `ML v6` (Python 3.12)
   - **Dependencies:** `databricks-feature-engineering` and `databricks-sdk>=0.81.0`
   - Click **Apply**.

   Installing with `%pip` on an older environment works but is slow; the notebook keeps the `%pip` and restart commands commented, for when the panel isn't an option.
3. **Configure.** Open `notebooks/00_Config`, set the **`catalog`** widget (and anything else, see below), and run it. It checks your environment and prints what the workshop will create. Fix anything marked ❌.
4. **Follow `notebooks/01_Workshop_Step_by_Step`** from the top. It loads `00_Config` itself.

### What you will do

| Lab | You build | Time |
|---|---|---|
| 0 | Load the configuration | 2 min |
| 1 | Start the Lakebase online store (runs in the background) | 5 min |
| 2 | The labeled history, the feed (generator Job + continuous SDP), 13 streaming Feature Views, streaming materialization | 20 min |
| 3 | Compare offline-only vs combined features in MLflow; register combined champion and start serving | 15–25 min |
| 4 | Package it all as a Declarative Automation Bundle and deploy to dev | 20 min |
| 5 | Score transactions through the endpoint | 10 min |
| 5b | Drop a card-testing burst and watch the features and the score move | 10 min |
| 5c | Measure the lag of each hop with SQL | 5 min |
| 5d | Deploy the live monitor app | 5 min |
| 6 *(optional)* | Ship to production with one pull request | 15 min |
| Cleanup | Delete everything | 5 min |

Slow things start early and finish in the background (store, pipeline, endpoint), so you spend your time on the next lab, not waiting.

## Configuration reference

Everything is a widget of `00_Config`. Change a value there, re-run `00_Config`, and re-run the cell that uses it.

| Widget | Default | What it controls |
|---|---|---|
| `catalog` | the `catalog` in the root `databricks.yml` (`rtml_<you>` if unset) | Catalog for everything the workshop creates. Set it in `databricks.yml` so the notebooks and the bundle match. Use an existing one if you can't create catalogs |
| `schema` | `rtml_workshop` | Schema with the history, bronze/silver tables, Feature Views and model |
| `resource_suffix` | your user name | Added to workspace-level names (store, endpoints, job, pipeline, app) so several people can share a workspace |
| `online_store_name` | `rtml-<suffix>-store` | Lakebase online store. Put an existing store's name to reuse it |
| `generator_minutes` | `120` | How long the generator keeps writing files, then it stops by itself |
| `generator_interval_s` | `1` | Seconds between files |
| `generator_txns_per_file` | `4` | Average transactions per file |
| `generator_variation_pct` | `40` | Each file has between −40% and +40% of that number, at random |
| `git_folder` | `/Workspace/Users/<you>/rtml-realtime-ml` | Lab 4/6: your Git folder for the CI/CD repo |
| `prod_endpoint` | `rtml-fraud-prod` | Lab 6: production endpoint name |

The 13 **Feature Views** are the `STREAM_FEATURES` dictionary in `00_Config` (name → aggregation, column, rolling window). Add or change a line and every lab follows; the notebook also prints the equivalent `BUNDLE_VAR_stream_features` for the CLI bundles.

## One-go setup (master bundle)

The [`databricks.yml`](databricks.yml) at the repo root deploys **everything** in one bundle and sets it up with one job run. It includes the resource files of `ingestion/` and `rtml/` as they are, plus [`setup/`](setup/): the schema and an orchestration job.

```bash
# from the repo root (web terminal or your machine). The catalog must exist: databricks catalogs create rtml_<you>
databricks bundle validate --strict
databricks bundle deploy                  # schema, landing Volume, generator Job, continuous SDP, model Job, setup Job
databricks bundle run rtml_setup_all      # ~45-75 min, prints the app URL at the end
```

`rtml_setup_all` runs, in order (every task is re-runnable):

| Task | What it does |
|---|---|
| `create_history` | Creates `transactions_history` (Step 2a) unless it already has data |
| `start_feed` | Starts the continuous SDP if it isn't running, waits for the silver backfill, starts one generator run |
| `features_train_serve` | Runs the `rtml_fraud` job: online store, 13 Feature Views, training, serving endpoints, smoke test |
| `deploy_app` | Runs `app/deploy_app.py`: deploys the live monitor app and grants it read access to the online tables |

Names default to the same per-user names as `00_Config` (catalog `rtml_<you>`, `rtml-<you>-store`, `rtml-fraud-<you>`, `rtml-monitor-<you>`, ...), so the notebooks find what the bundle deployed. Override any of them with `--var`, e.g. `databricks bundle deploy --var catalog=main`. `bundle destroy` removes the schema, Volume, jobs and pipeline; the online store, Feature Views, serving endpoints and app are created by the setup job, so delete them with the notebook's **Cleanup** cell.

## Using the CLI instead of the notebooks

`00_Config` prints a block of `export` lines (its last cell); `config.env.example` has the same list with placeholders. With those set:

```bash
# 1. The feed: Volume + generator Job + continuous SDP. Needs <catalog>.<schema>.transactions_history (Step 2a of the notebook creates it).
cd ingestion && databricks bundle validate --strict && databricks bundle deploy
databricks bundle run txn_generator --no-wait                        # runs generator_minutes (2 h by default)
databricks bundle run txn_generator --no-wait --params duration_minutes=10   # or a short run

# 2. Online store, 13 Feature Views, training, serving, smoke test: Labs 1 to 3 and 5 as one job
cd ../rtml && databricks bundle deploy && databricks bundle run rtml_fraud

# 3. The live monitor app
cd .. && python app/deploy_app.py        # reads APP_NAME, ONLINE_STORE_NAME and the BUNDLE_VAR_* values
```

`python rtml/tools/sync_check.py <catalog> <schema> <feature_endpoint>` drops a file for a brand-new customer and times how long the feature endpoint takes to show it.

## How fresh is the data?

A Delta table feeding the Feature Views runs in continuous micro-batch mode: about **9 seconds** from an event to the Lakebase row, and about **12 seconds** to the value in the endpoint (measured with the defaults). Where the time goes:

| Hop | p50 | p95 |
|---|---|---|
| Event → file written (generator) | 0.5 s | ~1 s |
| File → silver (Auto Loader + SDP, 1 s trigger) | 1.9 s | 2.5 s |
| Event → silver | 2.5 s | 3.0 s |
| Event → Lakebase commit | 8.8 s | 11.4 s |

The last ~6 s is the Feature Views' managed materialization pipeline, which starts a micro-batch every ~5 s (not tunable). Need sub-second? Swap the Delta source for a Kafka `StreamSource` (real-time mode, p99 ~200 ms). Details and how to measure: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Cost and cleanup

These bill while they exist: the **continuous SDP**, the Feature Views' **streaming pipeline**, the **serving endpoints** (scale to zero) and the **app**. The generator stops by itself. When you finish, run the notebook's **Cleanup** cell (uncomment it first), `databricks bundle destroy` in `ingestion/` (and `rtml/`, and your dev bundle), and delete the online store if you don't share it. Do it the same day.

## Troubleshooting

See [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md). The most common: an old serverless environment (set ML v6 and the two dependencies), no rows in the live feed (the generator's run ended, re-run S2), or an empty online table (give the streaming materialization a minute after Step 2c).

## Credits

The structure of the labs, the Feature Views and the CI/CD starter follow Databricks Field Engineering's `rtml-workshop`, which uses Kafka. This version replaces the Kafka cluster with the file feed, runs the Lakebase sync continuously, and adds the lag measurements, the monitor app and the configuration notebook.
