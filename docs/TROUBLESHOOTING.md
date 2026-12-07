# Troubleshooting

## Environment

| Symptom | Cause and fix |
|---|---|
| `%pip install` takes many minutes, or `00_Config` says `databricks-sdk … is too old` | The serverless environment is old (Python 3.10, SDK 0.20). In the notebook's **Environment** panel set the base environment to **ML v6**, add `databricks-feature-engineering` and `databricks-sdk>=0.81.0`, and **Apply**. The `%pip` and restart cells in Step 0.1 are only a fallback |
| `00_Config`: *not inside the full repo* | You imported only the notebooks. Open the repo as a Git folder so `ingestion/` and `app/` sit next to `notebooks/` |
| `00_Config`: catalog doesn't exist and can't be created | Set the `catalog` widget to a catalog you can write to |
| `databricks bundle validate` rejects `features` / `streaming_mode` | CLI older than 1.24.0. Upgrade. If it still rejects `STREAMING_MODE_TYPE_MBM` for a Delta source, use the `table_trigger` fallback written in the generated file (not continuous: at most every 5 min) |

## The feed

| Symptom | Cause and fix |
|---|---|
| S2: *Pipeline … not found* / *Job … not found* | The `ingestion/` bundle isn't deployed, or its names differ from `00_Config`. Re-run S1's commands with the `export` lines printed by the notebook |
| Bundle deploy fails: `transactions_history` not found | The pipeline's backfill needs the history table. Run Step 2a first |
| S4: no `history` row | The pipeline's first update hasn't run its backfill yet (wait and re-run), or Step 2a hadn't run when the pipeline started |
| No live rows / files stopped | The generator's run ended (`generator_minutes`). Re-run S2: it starts a new run, and the data already in silver stays |
| Files land but nothing reaches silver | Check the SDP is running (S2), and look at its event log for expectation drops (`transaction_amount > 0`, ids and timestamp not null) |
| Don't full-refresh the pipeline | After Feature Views are materializing, a full refresh re-emits the history into the change feed |

## Feature Views and the online store

| Symptom | Cause and fix |
|---|---|
| Online store stays `PROVISIONING` | Normal for a few minutes. Step 2c waits up to 20 min. If it fails, check the Online Feature Store entitlement |
| The endpoint returns partial or null windows | A rolling window in the online store is complete one window after materialization starts: 10 min for the 10-minute features, 1 h for the 1-hour ones, a day for `*_24h`. Training is unaffected |
| Feature values don't move after a burst | Is the SDP running? Is the streaming materialization started (Step 2c)? Give it ~15 s: the managed pipeline ticks every ~5 s |
| The feature pipeline fails after you edited it | Don't edit the `databricks_feature_materialization_*` pipelines: changing their settings drops internal parameters and the next update fails. Tune upstream (generator, SDP trigger) |

## Model and serving

| Symptom | Cause and fix |
|---|---|
| *Columns are missing* when calling the endpoint | Every model input must be a declared feature. The request-time features (`transaction_amount`, `is_online`) are `RequestSource` features named like their columns (Step 2b) |
| The endpoint returns a class (0/1) instead of a probability | The model must be logged with `pyfunc_predict_fn="predict_proba"`; it returns `[P(legit), P(fraud)]` |
| *Endpoint not ready* | First deploy takes 5–7 min. Lab 5 waits for it |
| AUC around 0.5 | The label is random. With the workshop's synthetic data (a learnable rule plus bursts) it is ~0.93 |

## The monitor app

| Symptom | Cause and fix |
|---|---|
| `deploy_app.py`: *No Postgres database named …* | The online tables don't exist yet. Finish Step 2c (materialization creates the Lakebase database) |
| `deploy_app.py`: *not allowed to grant* | Run it as the person who created the online store (the Lakebase project owner), or run the three `GRANT` statements in `docs/ARCHITECTURE.md` by hand |
| The page is empty or flat | The SDP or the generator isn't running: the page only looks alive with traffic. Check `/api/health` on the app URL |
| Token / connection errors after an hour | The Lakebase OAuth token lasts 1 hour; the app refreshes it. If it keeps failing, redeploy with `python app/deploy_app.py` |

## Cleanup leftovers

- The Feature Views' streaming pipeline bills until you delete the Feature Views (the Cleanup cell does it before deleting the store).
- If Unity Catalog refuses to delete an online table (read-only parent schema), drop the table in Lakebase (Postgres) and delete it from the catalog afterwards.
