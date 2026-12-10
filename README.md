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

## Prerequisites

- A Unity Catalog workspace with **serverless** compute, permission to create a schema, and a catalog you can write to.
- **Lakebase / online feature store** and **Model Serving** enabled.
- **Feature Views** and **Feature Store resources in bundles** (Private Preview) enabled in the workspace.
- Lab 6 only: a GitHub repo and the one-time CI/CD setup in [`cicd_starter/README.md`](cicd_starter/README.md).

## Setup: deploy everything with the bundle (workspace UI)

The repo root is a Declarative Automation Bundle ([`databricks.yml`](databricks.yml)). One deploy creates the resources; one job run sets the whole system up.

1. **Clone the repo into the workspace.** *Workspace ▸ Create ▸ Git folder*, paste this repo's URL.
2. **Pick your catalog.** Open `databricks.yml` and, under `targets ▸ dev ▸ variables`, set `catalog:` to an existing catalog you can write to (default: `main`).
3. **Deploy.** With `databricks.yml` open, click the **Deployments** icon (rocket) in the bundle editor, choose the `dev` target, click **Deploy**, review, and confirm. This creates the schema, landing Volume, generator Job, continuous pipeline, model Job and setup Job.
4. **Run the setup.** In the **Bundle resources** pane, click the play icon next to **`rtml_setup_all`** (shown as `rtml-setup-all-<you>`). It takes about 45–75 minutes:
   `create_history` → `start_feed` → `features_train_serve` (online store, Feature Views, training, serving, smoke test) → `deploy_app`.
5. **Open the app.** The `deploy_app` task prints the URL; it is also under *Compute ▸ Apps* as `rtml-monitor-<you>`.

Every task is re-runnable. To update an existing deployment, deploy again and, in the job run, repair or run from `features_train_serve`. Prefer the CLI? See [docs/REFERENCE.md](docs/REFERENCE.md#using-the-cli-instead-of-the-workspace-ui).

### Whose names are these?

Workspace-level names are filled in from **the account that deploys**, via `${workspace.current_user.domain_friendly_name}` (for `jane.doe@acme.com` that is `jane-doe`): `rtml-setup-all-<you>`, `rtml-fraud-<you>`, `rtml-features-<you>`, `rtml-<you>-store`, `rtml-monitor-<you>`, and so on. Several attendees can deploy into one workspace without clashing.

The **catalog and schema are not per-user** (`main.rtml_workshop` by default). If attendees share a catalog, give each one their own `schema:` under `targets ▸ dev ▸ variables`, and set the same value in the `schema` widget of `notebooks/00_Config`.

## Or: follow the guided labs

The notebooks build the same system step by step.

1. In the notebook's **Environment** panel, set base environment `ML v6` and add `databricks-feature-engineering` and `databricks-sdk>=0.81.0`, then **Apply**.
2. Run `notebooks/00_Config` (it reads the catalog from `databricks.yml`, checks your environment, and prints what it will create).
3. Follow `notebooks/01_Workshop_Step_by_Step` from the top.

| Lab | You build | Time |
|---|---|---|
| 0 | Load the configuration | 2 min |
| 1 | Start the Lakebase online store (runs in the background) | 5 min |
| 2 | The labeled history, the feed (generator Job + continuous SDP), 13 streaming Feature Views, streaming materialization | 20 min |
| 3 | Compare offline-only vs combined features in MLflow; register the combined champion and start serving | 15–25 min |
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
| [`ingestion/`](ingestion/) | Bundle: landing Volume, the **generator Job** and the **continuous SDP** (the feed) |
| [`rtml/`](rtml/) | Bundle: Labs 1 to 3 and 5 as one automated job (store, Feature Views, training, serving, smoke test) |
| [`app/`](app/) | The **live monitor** Databricks App and `deploy_app.py` |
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
