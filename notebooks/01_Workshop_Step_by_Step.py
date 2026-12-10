# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Real-Time ML Workshop · Fraud detection without Kafka
# MAGIC ## Step-by-step notebook
# MAGIC
# MAGIC **Duration:** ~2 hours | **Level:** intermediate | **Audience:** ML engineers, data scientists, solution architects
# MAGIC
# MAGIC You will build a real-time fraud-detection system on Databricks, from raw events to a model that scores a card
# MAGIC transaction using features that are only seconds old. Everything runs inside Databricks: no Kafka, no cloud
# MAGIC infrastructure to provision, no network setup.
# MAGIC
# MAGIC ### What you'll build
# MAGIC ```
# MAGIC generator Job ──a JSON file / second──▶ UC Volume ──Auto Loader──▶ continuous SDP ──▶ transactions_silver
# MAGIC (one run, loop inside,                   (landing)                  (bronze → silver)   (history + live, change feed on)
# MAGIC  stops by itself)                                                                              │
# MAGIC                                                                                                ▼
# MAGIC    fraud model ◀── training set (point in time) ◀── 13 streaming Feature Views ──▶ Lakebase online store
# MAGIC        │                                                                                  │
# MAGIC        └─────────────▶ Model Serving endpoint ◀── automatic feature lookup ◀─────────────┘
# MAGIC ```
# MAGIC - A **file-based transaction feed**: a Job writes a JSON file every second into a Volume, and a **continuous Spark Declarative Pipeline (SDP)** turns the files into a Delta table.
# MAGIC - **13 streaming Feature Views** (counts, sums, averages, maxima, standard deviation over windows from 1 minute to 24 hours) on that table, kept fresh in the **Lakebase online feature store**.
# MAGIC - A **fraud model** trained on point-in-time correct features and served on a **Model Serving endpoint** that looks the live features up by itself.
# MAGIC - A **live monitor app** that charts the Lakebase updates in real time and lets you score transactions.
# MAGIC - Everything packaged as a **Declarative Automation Bundle**, ready to ship through CI/CD with one pull request.
# MAGIC
# MAGIC ### How to use this notebook
# MAGIC 1. Open `00_Config`, set the **`catalog`** widget (and anything else you want to change), and run it. This notebook loads it in Lab 0.
# MAGIC 2. Run the cells **top to bottom**. Each lab starts with a table: its goal, how long it takes, how to know it worked, and what to do if it doesn't.
# MAGIC 3. Cells marked **non-blocking** start something slow (store, pipeline, endpoint) and return immediately. Keep going: a later lab waits for it.
# MAGIC 4. Every lab has a **Genie prompt** you can paste into Genie Code instead of running the cells. Run either one; the result is the same.
# MAGIC 5. Re-running a cell is safe: cells reuse what exists instead of creating duplicates.
# MAGIC
# MAGIC ### Run order: start the slow steps first, so nobody waits
# MAGIC | Lab | What you do | Keeps running in the background |
# MAGIC |---|---|---|
# MAGIC | **0. Setup** | Load the configuration, create the schema | – |
# MAGIC | **1. Online feature store** | Start creating the Lakebase online store | Store provisioning |
# MAGIC | **2. Streaming Feature Views** | Generate the labeled history, deploy the feed (generator Job + continuous SDP), define the Feature Views, start streaming materialization | Generator Job, SDP, materialization pipeline |
# MAGIC | **3. Model and endpoint** | Train on the Feature Views, log with lineage, start the serving endpoint | Endpoint deploying (5–7 min) |
# MAGIC | **4. Bundles** | Write everything you built as a bundle and deploy it to dev | Endpoint finishes deploying |
# MAGIC | **5. Query** | Score transactions through the endpoint | – |
# MAGIC | **5b. Real-time demo** | Drop a card-testing burst and watch the features and the score move | – |
# MAGIC | **5c. Measure the lag** | See how long each hop of the pipeline takes | – |
# MAGIC | **5d. Live monitor app** | Deploy the app that charts Lakebase updates and scores transactions | App |
# MAGIC | **6. Ship it** *(optional, needs GitHub)* | One pull request: plan, merge, deploy, train and serve in prod | Prod job |
# MAGIC | **Cleanup** | Delete everything (the SDP and the endpoints bill while they exist) | – |
# MAGIC
# MAGIC ### Prerequisites
# MAGIC - A Unity Catalog workspace with **serverless** compute, and permission to create a schema (and a catalog, or an existing catalog you can write to).
# MAGIC - The notebook's **Environment** set to base environment **ML v6** with the dependencies `databricks-feature-engineering` and `databricks-sdk>=0.81.0` (Step 0.1).
# MAGIC - **Lakebase / online feature store** and **Model Serving** enabled.
# MAGIC - **Feature Views** and **Feature Store resources in bundles** (Private Preview) enabled in the workspace.
# MAGIC - **Databricks CLI 1.24.0 or above**, in the web terminal or on your machine: Lab 2 deploys the `ingestion/` bundle and Lab 4 the feature bundle.
# MAGIC - This **whole repo** available to the notebook (open it as a Git folder, or clone it and import it), not only the two notebooks: the labs read `ingestion/`, `app/` and `cicd_starter/`.
# MAGIC - Lab 6 only: a GitHub repo built from `cicd_starter/` (its README lists the one-time setup).
# MAGIC
# MAGIC ### Cost
# MAGIC The continuous SDP, the Feature Views' streaming pipeline, the serving endpoints and the app all bill while they exist. The generator Job stops by itself after `generator_minutes`. Run **Cleanup** when you finish.
# MAGIC
# MAGIC ### Why streaming-only, on a Delta table fed by files
# MAGIC Every Feature View reads `transactions_silver` with a `DeltaTableSource` and is materialized with `StreamingMode()`: a streaming pipeline reads the table's **change data feed** and keeps the online store fresh, so the model sees recent card activity within seconds. Training needs no offline copy: `create_training_set` computes point-in-time feature values from the same table (90 days of history plus the live rows).
# MAGIC
# MAGIC > ⚖️ **Trade-off vs. a Kafka stream.** A `StreamSource` on Kafka runs in true real-time mode (p99 ~200 ms). A `DeltaTableSource` runs in continuous **micro-batch** mode: expect **about 10–12 seconds** from the file landing to the value in the endpoint (measured; Lab 5c shows where the time goes). That is real-time for most fraud signals (velocity over minutes), and it needs nothing but a Volume. Need sub-second? Keep this design and swap the source for Kafka.
# MAGIC
# MAGIC <div style="border-left:6px solid #dc2626; background:#fef2f2; color:#b91c1c; padding:10px 14px; border-radius:6px;"><b>Workshop latency, not production latency.</b> The seconds you'll measure come from the Kafka-free path this workshop uses (files &rarr; <a href="https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/index/">Auto Loader</a> &rarr; pipeline &rarr; Delta <a href="https://docs.databricks.com/aws/en/tables/features/change-data-feed/">change data feed</a> &rarr; micro-batch materialization). Real event streams are much faster: Feature Views on a Kafka <code>StreamSource</code> deliver a <a href="https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/">p99 end-to-end latency of about 200 ms</a>.</div>
# MAGIC
# MAGIC > 💡 **Pre-provision the online store.** Provisioning takes a few minutes. If you run a workshop for others, run Lab 1 beforehand: Lab 1 detects and reuses the store.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔧 Lab 0: Setup
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Load the workshop configuration and prepare your catalog and schema. |
# MAGIC > | ⏱️ **Time** | 2 minutes |
# MAGIC > | ✅ **You'll know it worked when** | `00_Config` prints a summary of every name and a list of ✅ checks, and ends with *Configuration OK*. |
# MAGIC > | 🛟 **If it fails** | Read the ❌ lines it prints. Most are fixed by changing a widget in `00_Config` (for example a `catalog` you can write to), then re-running this cell. |
# MAGIC
# MAGIC Every variable of the workshop (catalog, names, generator settings, the list of Feature Views) is defined in **`00_Config`**. To change something, change it there, re-run `00_Config`, and re-run the cell that uses it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 0.1: Set up the serverless environment (once, before running anything)
# MAGIC The labs need a recent Python stack. Configure it in the notebook's **Environment** side panel (the ⚙️ icon on the right). It's fast and cached, unlike `%pip` on top of an old environment, which can take minutes.
# MAGIC
# MAGIC | Setting | Value |
# MAGIC |---|---|
# MAGIC | **Base environment** | **ML v6** (Python 3.12). It already includes XGBoost, scikit-learn and MLflow |
# MAGIC | **Dependencies** (add both) | `databricks-feature-engineering` and `databricks-sdk>=0.81.0` |
# MAGIC
# MAGIC Click **Apply**, then run the notebook. `00_Config` checks the SDK version and tells you if the environment isn't the right one.
# MAGIC
# MAGIC > Only if you can't use the panel: in the `%pip` cell below, delete the leading `# ` so the cell starts with `%pip`, run it, then uncomment and run the restart cell. This is slower and clears the notebook's variables.

# COMMAND ----------

# %pip install -q databricks-feature-engineering "databricks-sdk>=0.81.0"

# COMMAND ----------

# Fallback, only when needed: run after the %pip cell above.
# dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 0.2: Load the configuration
# MAGIC The next cell runs `00_Config` with `%run`, so its widgets and variables are available here.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

# DBTITLE 1,Imports used by the labs
import time
from datetime import timedelta
import pyspark.sql.functions as F

print(f"Ready: {catalog_name}.{schema_name} | store {ONLINE_STORE_NAME} | endpoint {ENDPOINT_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🌐 Lab 1: Create the Online Feature Store (start it, don't wait)
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Start a Lakebase online store; it serves features to the model at low latency. |
# MAGIC > | ⏱️ **Time** | 5 minutes of work; provisioning continues in the background through Lab 2 |
# MAGIC > | ✅ **You'll know it worked when** | The cell prints *Creating* or *Reusing*. The store reaches `AVAILABLE` a few minutes later (Lab 2 waits for it). |
# MAGIC > | 🛟 **If it fails** | An entitlement error means the Online Feature Store isn't enabled in the workspace: ask a workspace admin. |
# MAGIC
# MAGIC The online store is a **Lakebase**-backed store that serves features to the model at low latency. Provisioning takes a few minutes, so it starts first.
# MAGIC
# MAGIC > 🚨 **Only if needed**: if you already have an online store, set the `online_store_name` widget in `00_Config` to its name and re-run `00_Config`. This cell reuses an existing store and only creates one if none exists.
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt:**
# MAGIC > ```
# MAGIC > Check whether an online feature store named <online_store_name> exists in this
# MAGIC > workspace. If it doesn't, create one with capacity CU_1. Don't wait for it to
# MAGIC > become available; just tell me its current state.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,Start creating the online store (non-blocking)
from databricks.feature_engineering import FeatureEngineeringClient
fe = FeatureEngineeringClient()

store = None
try:
    store = fe.get_online_store(name=ONLINE_STORE_NAME)
except Exception:
    store = None

if store is not None:
    print(f"♻️ Reusing online store '{ONLINE_STORE_NAME}' (state: {store.state})")
else:
    fe.create_online_store(name=ONLINE_STORE_NAME, capacity="CU_1")   # Valid: CU_1, CU_2, CU_4, CU_8
    print(f"⏳ Creating online store '{ONLINE_STORE_NAME}'. Continue to Lab 2; Lab 2 waits for it before materializing online.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🏗️ Lab 2: Streaming Feature Views on a file-fed Delta table
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Create the transaction feed, define the Feature Views on it, and keep them fresh in the online store. |
# MAGIC > | ⏱️ **Time** | ~20 minutes (the SDP's first start takes a few minutes) |
# MAGIC > | ✅ **You'll know it worked when** | `transactions_silver` has a `stream` row and a `history` row (S4), and Step 2c prints *Streaming materialization started*. |
# MAGIC > | 🛟 **If it fails** | Check that the generator Job and the pipeline are running (S2, S3). A step that says *not found* means the ingestion bundle wasn't deployed (S1). |
# MAGIC
# MAGIC **This is the core of the RTML stack.** A Feature View declares *what* a feature is (source, aggregation, time window, entity, timestamp). Databricks keeps it fresh in the online store as events arrive and computes it point-in-time correctly for training.
# MAGIC
# MAGIC | Without Feature Views | With streaming Feature Views |
# MAGIC |---|---|
# MAGIC | Custom stream processing code per feature, rewritten by MLE for serving | One definition for training and serving |
# MAGIC | Training/serving skew: features rebuilt differently offline | Training computes the same feature point-in-time from the source table's history |
# MAGIC | Hand-run consumers and online-store writers | Managed streaming materialization that reads the table's change feed |
# MAGIC
# MAGIC ### The data path (no Kafka)
# MAGIC ```
# MAGIC generator Job ──JSON file / 1 s──▶ Volume ──Auto Loader──▶ continuous SDP ──▶ transactions_silver ──change feed──▶ Feature Views ──▶ online store
# MAGIC   (loop inside the run, stops after 2 h)      (landing)         (bronze → silver)    (history + live)                 (StreamingMode)
# MAGIC ```
# MAGIC
# MAGIC ### Step 2a: Generate labeled transaction history
# MAGIC
# MAGIC `transactions_history` is the **labeled history**: 90 days of synthetic card transactions (about 1 million rows) with an `is_fraud` label. Its size gives training enough examples to learn from. It isn't a feature source on its own. The SDP's one-time **backfill flow** copies it into `transactions_silver`, so that table holds 90 days of history plus everything the generator writes afterwards. That one table gives you:
# MAGIC - **Labels** for training (Lab 3).
# MAGIC - **History** for the streaming Feature Views, so training sees 90 days of point-in-time feature values.
# MAGIC
# MAGIC The second insert plants **card-testing bursts**: 150 customers each make 12 online transactions within 10 minutes, all labeled fraud. That's the short-window velocity signal the streaming features capture.

# COMMAND ----------

# DBTITLE 1,Generate synthetic transactions with fraud bursts (labeled history)
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE transactions_history (
# MAGIC     transaction_id STRING, customer_id STRING, merchant_id STRING,
# MAGIC     transaction_amount DOUBLE, transaction_timestamp TIMESTAMP,
# MAGIC     merchant_category STRING, is_online BOOLEAN, country_code STRING, is_fraud INT
# MAGIC );
# MAGIC
# MAGIC -- Normal traffic: 1,000,000 transactions over the last 90 days (the training base; the ingestion bundle's backfill copies it into silver).
# MAGIC -- Learnable label: online AND amount > 1200 is fraud 2% of the time (~0.3% overall); everything else is legitimate. The bursts below add the second signal.
# MAGIC INSERT INTO transactions_history
# MAGIC SELECT
# MAGIC     uuid(), customer_id, merchant_id, amount, ts, category, is_online, country,
# MAGIC     CASE WHEN is_online AND amount > 1200 AND rand() < 0.02 THEN 1 ELSE 0 END
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         concat('CUST_', cast(floor(rand() * 5000) AS STRING)) AS customer_id,
# MAGIC         concat('MERCH_', cast(floor(rand() * 500) AS STRING)) AS merchant_id,
# MAGIC         round(rand() * 2000 + 1, 2) AS amount,
# MAGIC         current_timestamp() - make_interval(0, 0, 0, floor(rand() * 90), floor(rand() * 24), floor(rand() * 60), floor(rand() * 60)) AS ts,
# MAGIC         (array('grocery','electronics','travel','dining','gas','entertainment','online_retail'))[floor(rand() * 7)] AS category,
# MAGIC         rand() > 0.6 AS is_online,
# MAGIC         (array('US','UK','DE','FR','JP','BR','IN'))[floor(rand() * 7)] AS country
# MAGIC     FROM range(1000000)
# MAGIC );
# MAGIC
# MAGIC -- Card-testing bursts: 150 customers x 12 online transactions within 10 minutes, labeled fraud
# MAGIC INSERT INTO transactions_history
# MAGIC SELECT
# MAGIC     uuid(),
# MAGIC     concat('CUST_', cast(b.cust AS STRING)),
# MAGIC     concat('MERCH_', cast(floor(rand() * 500) AS STRING)),
# MAGIC     round(rand() * 1600 + 400, 2),
# MAGIC     b.burst_start + make_interval(0, 0, 0, 0, 0, floor(rand() * 10), floor(rand() * 60)),
# MAGIC     (array('electronics','online_retail'))[floor(rand() * 2)],
# MAGIC     true,
# MAGIC     (array('US','UK','DE','FR','JP','BR','IN'))[floor(rand() * 7)],
# MAGIC     1
# MAGIC FROM (
# MAGIC     SELECT floor(rand() * 5000) AS cust,
# MAGIC            current_timestamp() - make_interval(0, 0, 0, 1 + floor(rand() * 88), floor(rand() * 24), 0, 0) AS burst_start
# MAGIC     FROM range(150)
# MAGIC ) b
# MAGIC CROSS JOIN range(12);
# MAGIC
# MAGIC SELECT count(*) AS transactions, round(avg(is_fraud) * 100, 1) AS fraud_rate_pct
# MAGIC FROM transactions_history;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2a-2: Live transaction helpers (used by the Lab 5b burst and as a fallback)
# MAGIC
# MAGIC The **generator Job** (next section) is the normal source of live traffic: it drops one JSON file every second into the landing Volume. These helpers write **the same kind of file** from the notebook, so that
# MAGIC - `publish()` is the one place the notebook adds events (used for the Lab 5b card-testing burst), and every event goes through the same path: **Volume → SDP → silver → Feature Views**;
# MAGIC - `run_traffic()` can generate normal traffic from the notebook if the Job's 2 hours have run out.
# MAGIC
# MAGIC There's nothing else to keep in sync: no backfill table, no second copy of the labels. The SDP appends every file to `transactions_silver`, which also holds the labels.
# MAGIC
# MAGIC Nothing runs yet; this cell only defines the helpers.

# COMMAND ----------

# DBTITLE 1,Live transaction helpers (write JSON files to the landing Volume)
import json, os, random, uuid
from datetime import datetime, timezone

CATEGORIES = ["grocery", "electronics", "travel", "dining", "gas", "entertainment", "online_retail"]
COUNTRIES = ["US", "UK", "DE", "FR", "JP", "BR", "IN"]

def make_transactions(n, customer_id=None, burst=False):
    """n transactions timestamped now, as a list of dicts. burst=True mimics card testing for one customer (labeled fraud)."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    rows = []
    for _ in range(n):
        amount = round(random.uniform(400, 2000) if burst else random.uniform(1, 2000), 2)
        online = True if burst else random.random() > 0.6
        rows.append({
            "transaction_id": str(uuid.uuid4()),
            "customer_id": customer_id or f"CUST_{random.randrange(5000)}",
            "merchant_id": f"MERCH_{random.randrange(500)}",
            "transaction_amount": amount,
            "transaction_timestamp": ts,
            "merchant_category": random.choice(["electronics", "online_retail"]) if burst else random.choice(CATEGORIES),
            "is_online": online,
            "country_code": random.choice(COUNTRIES),
            "is_fraud": 1 if burst else int(online and amount > 1200 and random.random() < 0.02),
        })
    return rows

def publish(records):
    """Drop one JSON-lines file into the landing Volume. The SDP ingests it within seconds. Written under a hidden
    name and renamed, so Auto Loader never sees a half-written file."""
    final = f"{LANDING_PATH}/txns_{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}_nb{uuid.uuid4().hex[:6]}.json"
    tmp = f"{LANDING_PATH}/_inflight_{os.path.basename(final)}"
    with open(tmp, "w") as f:
        f.write("\n".join(json.dumps(r) for r in records) + "\n")
    os.rename(tmp, final)
    return len(records)

def run_traffic(minutes, per_batch=20, every_s=5):
    """Fallback traffic from the notebook: per_batch transactions every every_s seconds (the generator Job does this for 2 h)."""
    end, sent = time.time() + minutes * 60, 0
    while time.time() < end:
        sent += publish(make_transactions(per_batch))
        time.sleep(every_s)
    print(f"✅ Wrote {sent:,} live transactions to {LANDING_PATH} over {minutes} min")

print("✅ Helpers ready: make_transactions(), publish(), run_traffic()")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚡ Ingestion pre-work: the transaction feed (replaces the Kafka pre-work)
# MAGIC
# MAGIC > 🚨 **Required: every feature in this workshop reads this feed.** It takes about 15 minutes, mostly waiting for the serverless pipeline's first start. There is no infrastructure to provision.
# MAGIC
# MAGIC ### What gets deployed (from the repo's `ingestion/` folder)
# MAGIC | Resource | What it does |
# MAGIC |---|---|
# MAGIC | **Volume** `landing` | Landing zone: one small JSON file per tick |
# MAGIC | **Job** `rtml-txn-generator-<suffix>` | One run writes a file of ~4 transactions (random, ±40%) **every second** and **stops after `generator_minutes`** (2 hours by default). The loop is inside the run: the Job has **no schedule** |
# MAGIC | **Pipeline** `rtml-txn-pipeline-<suffix>` | A **continuous** serverless SDP: Auto Loader reads the Volume into `transactions_raw` (bronze), then `transactions_silver` (typed, validated, **change data feed on**). A one-time flow also copies `transactions_history` into silver |
# MAGIC
# MAGIC ### Run order and timing
# MAGIC 1. **S1** (needs Labs 0 and 2a done): deploy the bundle from a terminal (the web terminal is already signed in; on your laptop run `databricks auth login` first). A continuous pipeline starts as soon as it's created.
# MAGIC 2. **S2:** make sure the pipeline is running and **start the generator Job**. Its 2-hour clock starts now, so **run S2 when you are ready to work through Labs 2b to 5d** (the generator runs for `generator_minutes`, 120 by default). If the time runs out, run S2 again: the data already in the table stays.
# MAGIC 3. **S3, S4:** check that files are landing and that `transactions_silver` shows a `stream` row **and** a `history` row.
# MAGIC
# MAGIC ### Permissions
# MAGIC You need to be able to create a Volume, a Job and a serverless pipeline in your schema. No network allow-lists, secrets, connections or brokers.
# MAGIC
# MAGIC ### Why a file feed works as a source for the Feature Views
# MAGIC The pipeline's silver table has `delta.enableChangeDataFeed = true`. A Feature View with a `DeltaTableSource` plus `StreamingMode()` (Step 2c) reads that change feed continuously. The feature pipeline starts from the **latest table version**, so only events after Step 2c count in the online store (same rule as before: a 10-minute window is complete 10 minutes later).

# COMMAND ----------

# DBTITLE 1,S1: Deploy the ingestion bundle (terminal commands)
assert spark.catalog.tableExists(HISTORY_TABLE), "Run Step 2a first: the pipeline's backfill flow reads the history table."

ingestion_vars = {
    "catalog": catalog_name, "schema": schema_name, "volume": LANDING_VOLUME,
    "job_name": GENERATOR_JOB_NAME, "pipeline_name": PIPELINE_NAME,
}
print("👉 Terminal commands (web terminal, or your machine):\n")
print(f"cd {REPO_ROOT or '<path-to-this-repo>'}/ingestion")
for k, v in ingestion_vars.items():
    print(f"export BUNDLE_VAR_{k}={v}")
print("databricks bundle validate --strict\ndatabricks bundle deploy")
print("\nThe bundle creates the Volume, the generator Job and the continuous pipeline. Then run S2.")

# COMMAND ----------

# DBTITLE 1,S2: Make sure the pipeline is running, then start the generator Job (non-blocking)
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()

# -- Pipeline: continuous. A bundle deploy normally starts it; start an update only if it's idle --
pipeline = next((p for p in w.pipelines.list_pipelines() if p.name == PIPELINE_NAME), None)
assert pipeline, f"Pipeline '{PIPELINE_NAME}' not found. Run S1's commands first."
pipeline_state = str(w.pipelines.get(pipeline.pipeline_id).state)
if "RUNNING" in pipeline_state:
    print(f"♻️ Pipeline '{PIPELINE_NAME}' is already running")
else:
    w.pipelines.start_update(pipeline.pipeline_id)
    print(f"⏳ Started pipeline '{PIPELINE_NAME}' (state was {pipeline_state})")

# -- Generator Job: one run = the whole 2-hour loop. Start one only if none is active --
job = next(iter(w.jobs.list(name=GENERATOR_JOB_NAME)), None)
assert job, f"Job '{GENERATOR_JOB_NAME}' not found. Run S1's commands first."
active = list(w.jobs.list_runs(job_id=job.job_id, active_only=True))
if active:
    run_id = active[0].run_id
    print(f"♻️ Generator already running (run {run_id}); not starting another")
else:
    run_id = w.jobs.run_now(job_id=job.job_id, job_parameters={
        "duration_minutes": str(GENERATOR_MINUTES), "interval_seconds": str(GENERATOR_INTERVAL_S),
        "txns_per_file": str(GENERATOR_TXNS_PER_FILE), "variation_pct": str(GENERATOR_VARIATION_PCT),
    }).run_id
    print(f"🚀 Generator started: ~{GENERATOR_TXNS_PER_FILE} txns (±{GENERATOR_VARIATION_PCT}%) every {GENERATOR_INTERVAL_S}s for {GENERATOR_MINUTES} min")
print(f"   Run: {w.jobs.get_run(run_id).run_page_url}")
print("👉 Don't wait: the pipeline's first start takes a few minutes. Run S3 and S4 to check, and keep going.")

# COMMAND ----------

# DBTITLE 1,S3: Check that files are landing
files = sorted(f for f in os.listdir(LANDING_PATH) if f.startswith("txns_"))
if files:
    newest_age = time.time() - os.path.getmtime(f"{LANDING_PATH}/{files[-1]}")
    print(f"📁 {len(files):,} files in {LANDING_PATH}; newest is {newest_age:.0f}s old (the Job writes one every {GENERATOR_INTERVAL_S}s)")
    print(open(f"{LANDING_PATH}/{files[-1]}").readline().strip())
else:
    print("⏳ No files yet: the Job is still starting (serverless cold start, ~1-2 min). Run this cell again.")
run = w.jobs.get_run(run_id)
print(f"Job run state: {run.state.life_cycle_state.value}")
# Pass: a newest file a few seconds old. Files stop after GENERATOR_MINUTES: the run then ends with SUCCESS.

# COMMAND ----------

# DBTITLE 1,S4: Check silver (stream + history) and the change data feed
def wait_for_table(name, timeout_min=15):
    """The silver table is readable only after the pipeline's first update (typically a few minutes)."""
    start = time.time()
    while True:
        try:
            spark.table(name).limit(1).collect()
            return
        except Exception:
            if time.time() - start > timeout_min * 60:
                raise TimeoutError(f"{name} not readable after {timeout_min} min")
            print(f"   ⏳ waiting for {name} ... 20s"); time.sleep(20)

wait_for_table(SILVER_TABLE)
cdf = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {SILVER_TABLE}").collect()}.get("delta.enableChangeDataFeed")
assert cdf == "true", f"{SILVER_TABLE} needs delta.enableChangeDataFeed=true: streaming Feature Views read its change feed"
print(f"✅ {SILVER_TABLE} is readable and its change data feed is on")
display(spark.sql(f"""
    SELECT record_source, count(*) AS records,
           min(transaction_timestamp) AS earliest, max(transaction_timestamp) AS latest
    FROM {SILVER_TABLE}
    GROUP BY record_source
"""))
# Pass: a 'stream' row with a recent 'latest', and a 'history' row covering the last 90 days.
# 'history' missing: the pipeline's first update hasn't run its backfill yet (or Step 2a hadn't run). Wait and re-run.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2b: Define streaming Feature Views on the silver table
# MAGIC
# MAGIC Thirteen per-customer features, all read from `transactions_silver`, the table the SDP keeps current. They mix **five aggregations** and **five rolling windows**, so the model sees both sudden bursts and the customer's longer baseline:
# MAGIC
# MAGIC | Feature View | Aggregation | Rolling window | Fraud signal |
# MAGIC |---|---|---|---|
# MAGIC | `txn_count_1m` | Count | 1 minute | Automated card testing: attempts within seconds |
# MAGIC | `txn_count_10m` | Count | 10 minutes | Card testing: many attempts in minutes |
# MAGIC | `txn_count_1h`, `txn_count_6h`, `txn_count_24h` | Count | 1 h, 6 h, 24 h | Elevated activity against the customer's normal rhythm |
# MAGIC | `amount_sum_10m`, `amount_sum_1h`, `amount_sum_24h` | Sum | 10 min, 1 h, 24 h | Cash-out: large spend in a short time |
# MAGIC | `amount_avg_1h`, `amount_avg_24h` | Average | 1 h, 24 h | Baseline ticket size; compare it with the current amount |
# MAGIC | `amount_max_1h`, `amount_max_24h` | Max | 1 h, 24 h | One unusually large purchase |
# MAGIC | `amount_std_24h` | Std. deviation (population) | 24 h | Erratic spending |
# MAGIC
# MAGIC Plus two **request-time features** the caller sends with each transaction: `transaction_amount` and `is_online`.
# MAGIC
# MAGIC The source is a `DeltaTableSource` on the silver table, so column references are **plain column names**: `customer_id`, `transaction_timestamp`, `transaction_amount`. (A Kafka `StreamSource` would address them as paths into the message, `value.customer_id`.) At training and serving time you use the same names.
# MAGIC
# MAGIC Rules for streaming Feature Views:
# MAGIC - On a `DeltaTableSource`, streaming aggregations use **rolling** windows only (no sawtooth, tumbling or sliding); supported streaming aggregations are Count, Sum, Avg, Min, Max and StddevPop (plus First/Last variants).
# MAGIC - The source table must have **change data feed** on (the SDP sets it). The streaming pipeline reads that feed and starts from the **latest table version**, so it ignores rows already in the table.
# MAGIC - They materialize to the **online store only**. Training doesn't need an offline copy: `create_training_set` computes point-in-time values from the silver table (history + live rows).
# MAGIC - `compute_features` doesn't support streaming features; `create_training_set` does (Lab 3).
# MAGIC
# MAGIC These are the **same definitions** Lab 4 writes into the bundle, so what you test here is what ships.
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt:**
# MAGIC > ```
# MAGIC > On the Delta table <catalog>.rtml_workshop.transactions_silver, create 13 Feature
# MAGIC > Views keyed on customer_id with transaction_timestamp as the timeseries column,
# MAGIC > all with rolling windows: txn_count_1m, _10m, _1h, _6h, _24h (count of
# MAGIC > transaction_id); amount_sum_10m, _1h, _24h (sum of transaction_amount);
# MAGIC > amount_avg_1h, _24h (average); amount_max_1h, _24h (max); and amount_std_24h
# MAGIC > (population standard deviation, 24 hours). Register them in <catalog>.rtml_workshop.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,Define and register the streaming Feature Views
from databricks.feature_engineering.entities import DeltaTableSource, AggregationFunction, Count, Sum, Avg, Max, StddevPop, RollingWindow

wait_for_table(SILVER_TABLE)   # defined in S4; the SDP's first update creates and fills it
silver_source = DeltaTableSource(catalog_name=catalog_name, schema_name=schema_name, table_name="transactions_silver")
OPERATORS = {"count": Count, "sum": Sum, "avg": Avg, "max": Max, "std": StddevPop}

stream_features, created = [], []
for name, (agg, field, window) in STREAM_FEATURES.items():
    full_name = f"{catalog_name}.{schema_name}.{name}"
    try:
        stream_features.append(fe.get_feature(full_name=full_name))          # re-runnable
    except Exception:
        stream_features.append(fe.create_feature(
            catalog_name=catalog_name, schema_name=schema_name, name=name,
            source=silver_source, entity=["customer_id"], timeseries_column="transaction_timestamp",
            function=AggregationFunction(OPERATORS[agg](input=field), RollingWindow(window_duration=window)),
        ))
        created.append(name)
    print(f"   • {full_name}  ({agg} of {field}, rolling {window})")
print(f"✅ {len(stream_features)} streaming Feature Views registered ({len(created)} new)")

# Model Serving hands the model ONLY declared features (no keys, no raw request columns). The values the caller sends
# with each request (transaction_amount, is_online) must therefore be declared as RequestSource features. They are
# pass-through: nothing to materialize, and the feature must be named like its column.
from databricks.feature_engineering.entities import RequestSource, FieldDefinition, ScalarDataType, ColumnSelection
REQUEST_FEATURE_NAMES = ["transaction_amount", "is_online"]
request_source = RequestSource(schema=[
    FieldDefinition(name="transaction_amount", data_type=ScalarDataType.DOUBLE),
    FieldDefinition(name="is_online", data_type=ScalarDataType.INTEGER),
])
request_features = []
for name in REQUEST_FEATURE_NAMES:
    try:
        request_features.append(fe.get_feature(full_name=f"{catalog_name}.{schema_name}.{name}"))
    except Exception:
        request_features.append(fe.create_feature(
            catalog_name=catalog_name, schema_name=schema_name, name=name,
            source=request_source, function=ColumnSelection(name),
        ))
    print(f"   • {catalog_name}.{schema_name}.{name}  (request-time value)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2c: Materialize online in real-time (streaming) mode
# MAGIC
# MAGIC By now the online store has had time to provision. This cell waits only if it isn't `AVAILABLE` yet, then starts **one streaming pipeline** for all 13 Feature Views (`trigger=StreamingMode()`). It reads the silver table's change feed in micro-batches and writes to the online store as the SDP commits new rows, so expect freshness on the order of **tens of seconds** (measured here: about 12 seconds from the file landing in the Volume to the value in the endpoint; event to silver ~2.5 s with the SDP flows on a 1-second trigger interval, then the materialization micro-batches every 5 s). On a Kafka `StreamSource` the same call runs in true real-time mode (RTM, ~200 ms); on a Delta source the platform runs it as micro-batch (MBM).
# MAGIC
# MAGIC > 🚨 **When values are complete:** in the online store, a rolling window only covers events after the pipeline starts. Each feature is complete one window after this cell runs: 10 minutes for the 10-minute ones, an hour for the 1-hour ones, a day for the 24-hour ones (the endpoint returns partial windows until then). Training is unaffected: it computes from the silver table's full history.
# MAGIC
# MAGIC This step also starts a **feature serving endpoint** (no model) that returns the raw streaming values, so Lab 5b can show them change. It deploys in the background.
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt:**
# MAGIC > ```
# MAGIC > Wait until the online store <online_store_name> is AVAILABLE. Then materialize
# MAGIC > all 13 streaming Feature Views (txn_count_*, amount_sum_*, amount_avg_*, amount_max_*, amount_std_*) to that online store in
# MAGIC > streaming mode with table prefix fraud_stream_online. Then create a feature spec
# MAGIC > with the three features and start a feature serving endpoint for it without
# MAGIC > waiting.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,Wait for the online store, then start streaming materialization
from databricks.feature_engineering.entities import OnlineStoreConfig, StreamingMode

def wait_for_online_store(name, timeout_min=20):
    start = time.time()
    while True:
        state = str(fe.get_online_store(name=name).state)
        if "AVAILABLE" in state:
            print(f"✅ Online store '{name}' is AVAILABLE")
            return
        if time.time() - start > timeout_min * 60:
            raise TimeoutError(f"Online store '{name}' still {state} after {timeout_min} min")
        print(f"   ⏳ {state} ... checking again in 15s")
        time.sleep(15)

wait_for_online_store(ONLINE_STORE_NAME)

to_start = [f for f, n in zip(stream_features, STREAM_FEATURES) if n in created]
if to_start:
    fe.materialize_features(
        features=to_start,
        online_config=OnlineStoreConfig(
            catalog_name=catalog_name, schema_name=schema_name, table_name_prefix="fraud_stream_online",
            online_store_name=ONLINE_STORE_NAME,
        ),
        trigger=StreamingMode(),
    )
    print(f"✅ Streaming materialization started for: {', '.join(n for n in STREAM_FEATURES if n in created)}")
else:
    print("♻️ All streaming Feature Views were already materializing")

# COMMAND ----------

# DBTITLE 1,Start a feature serving endpoint for the live features (non-blocking)
from databricks.feature_engineering.entities.feature_serving_endpoint import EndpointCoreConfig, ServedEntity

try:
    fe.create_feature_spec(name=FEATURE_SPEC_NAME, features=stream_features)
except Exception as e:
    print(f"ℹ️ Feature spec: {e}")
try:
    fe.create_feature_serving_endpoint(
        name=FEATURE_ENDPOINT_NAME,
        config=EndpointCoreConfig(served_entities=ServedEntity(
            feature_spec_name=FEATURE_SPEC_NAME, workload_size="Small", scale_to_zero_enabled=True)),
    )
    print(f"⏳ Feature serving endpoint '{FEATURE_ENDPOINT_NAME}' is deploying. Lab 5b waits for it.")
except Exception as e:
    print(f"ℹ️ Feature serving endpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lab 3: Compare offline-only vs online + offline, then deploy the combined model
# MAGIC
# MAGIC The next cell reuses the root bundle scripts: register/materialize 5 batch features, train two XGBoost variants on exactly the same stratified 80/20 split, log paired MLflow child runs, and register `baseline` / combined `champion`. Both share amount and channel request fields. Compare PR-AUC (average precision), ROC-AUC and precision/recall at a 0.5% alert budget. Holdout metrics are calculated before refitting the fixed recipes on all rows.
# MAGIC
# MAGIC The random split is a synthetic demonstration, not a production time-based validation. The endpoint cell below deploys the exact combined champion version. The app's training tab links to both runs and reports actual uplift, including if none is observed.
# MAGIC
# MAGIC Original concepts and troubleshooting (the implementation below now compares both feature sets):
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Train a fraud model on the Feature Views and start a serving endpoint that looks features up by itself. |
# MAGIC > | ⏱️ **Time** | ~15 minutes; the endpoint deploys in the background through Lab 4 |
# MAGIC > | ✅ **You'll know it worked when** | The training cell prints an AUC-ROC around 0.9, the check cell shows the streaming features in the training set, and the endpoint is *creating*. |
# MAGIC > | 🛟 **If it fails** | *Columns are missing* when serving: every model input must be a declared feature (see the request-time features in Step 2b). Little training data: check that the `history` rows are in silver. |
# MAGIC
# MAGIC 1. **Train.** `create_training_set` joins each labeled transaction in `transactions_silver` to the streaming features **as they were at that moment**, computed from the silver table (90 days of history plus the live events the SDP has ingested). Each row only sees transactions before its own timestamp, so there's no leakage.
# MAGIC 2. **Log with lineage.** `fe.log_model` records which Feature Views the model uses. The endpoint then **looks up the live values from the online store automatically**: callers send only the customer ID, the timestamp, and the request fields.
# MAGIC 3. **Create the endpoint** without waiting. Deployment typically takes 5–7 minutes, which is what Lab 4 fills.
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt (train):**
# MAGIC > ```
# MAGIC > Build a point-in-time correct training set from
# MAGIC > <catalog>.rtml_workshop.transactions_silver (keep customer_id,
# MAGIC > transaction_timestamp, transaction_amount, is_online, and is_fraud as the label)
# MAGIC > with the 13 streaming Feature Views (counts, sums, averages, maxima and a standard deviation over 1 minute to 24 hours) plus the request-time transaction_amount and is_online.
# MAGIC > Train an XGBoost classifier that handles class imbalance and ignores the key
# MAGIC > columns, track AUC-ROC in MLflow, log it with fe.log_model so it keeps its
# MAGIC > feature lineage, and register it as <catalog>.rtml_workshop.fraud_detection_model.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,Train on Feature Views and log with lineage
# Reuse the same implementation as the automated job so notebook/app comparisons cannot drift.
import runpy
import sys
from pathlib import Path
from mlflow.tracking import MlflowClient
import mlflow

repo_root = Path(REPO_ROOT)  # discovered and checked by 00_Config
batch_spec = BATCH_FEATURES_STR
stream_spec = STREAM_FEATURES_STR
common = [f'--catalog={catalog_name}', f'--schema={schema_name}',
          f'--stream_features={stream_spec}', f'--batch_features={batch_spec}']
old_argv = sys.argv[:]
try:
    sys.argv = ['setup_features.py', *common, f'--online_store={ONLINE_STORE_NAME}']
    runpy.run_path(str(repo_root / 'rtml/src/setup_features.py'), run_name='__main__')
    sys.argv = ['train_and_register.py', *common]
    trained = runpy.run_path(str(repo_root / 'rtml/src/train_and_register.py'), run_name='__main__')
finally:
    sys.argv = old_argv
pdf, model = trained['pdf'], trained['model']
MODEL_COLS = trained['FEATURE_NAMES']
mlflow.set_registry_uri('databricks-uc')
model_version = MlflowClient().get_model_version_by_alias(MODEL_NAME, 'champion').version
print('Combined champion:', MODEL_NAME, model_version)
print('Comparison:', trained['results'])

# COMMAND ----------

# DBTITLE 1,Check: the streaming features in the training set
# Proof that the silver table's history is used in training: the streaming features are populated for historical rows
# and are much higher on fraud (burst) rows.
feature_cols = [col for col in pdf.columns if any(n in col for n in STREAM_FEATURES)]
summary = pdf.groupby("is_fraud")[feature_cols].mean().round(2)
summary["pct_rows_with_txn_count_10m"] = pdf.assign(p=pdf[next(col for col in feature_cols if "txn_count_10m" in col)].fillna(0) > 0).groupby("is_fraud")["p"].mean().mul(100).round(1)
display(summary.reset_index())
imp = dict(zip(MODEL_COLS, model.named_steps["xgb"].feature_importances_))
print("Feature importance:", {k: round(float(v), 3) for k, v in sorted(imp.items(), key=lambda x: -x[1])})
# If pct_rows_with_txn_count_10m is ~0, the SDP's history backfill hasn't landed in transactions_silver yet (ingestion pre-work S4).

# COMMAND ----------

# MAGIC %md
# MAGIC > 💡 **Step-by-step Genie prompt (endpoint):**
# MAGIC > ```
# MAGIC > Create or update a model serving endpoint named <endpoint_name> that serves the
# MAGIC > latest version of <catalog>.rtml_workshop.fraud_detection_model, workload size
# MAGIC > Small, scale to zero enabled. Start it and don't wait for it to be ready.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,Create the serving endpoint (non-blocking)
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput

w = WorkspaceClient()
served = [ServedEntityInput(
    entity_name=MODEL_NAME, entity_version=str(model_version),
    workload_size="Small", scale_to_zero_enabled=True,
)]

if ENDPOINT_NAME in [e.name for e in w.serving_endpoints.list()]:
    w.serving_endpoints.update_config(name=ENDPOINT_NAME, served_entities=served)
    print(f"🔄 Updating endpoint '{ENDPOINT_NAME}' to v{model_version}")
else:
    w.serving_endpoints.create(name=ENDPOINT_NAME, config=EndpointCoreConfigInput(served_entities=served))
    print(f"⏳ Creating endpoint '{ENDPOINT_NAME}' (typically 5–7 min).")
print("👉 Don't wait: move on to Lab 4. Lab 5 checks the endpoint is ready before querying.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lab 4: Package what you built as a bundle (optional original exercise)
# MAGIC
# MAGIC **For the five-tab app and paired comparison, use the existing repo-root bundle and `rtml/` scripts.** Lab 3 above now uses those shared scripts. The bundle generator below is preserved as the original streaming-only packaging exercise: it does not include the new batch baseline/comparison. Do not deploy that generated single-model job over the combined champion if you want to preserve the new app story.
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Write the Feature Views, their materialization and the train-and-serve job as a Declarative Automation Bundle, and deploy it to dev. |
# MAGIC > | ⏱️ **Time** | ~20 minutes. **No Genie prompt:** bundle code must be deterministic, so a cell writes it from the exact definitions you built |
# MAGIC > | ✅ **You'll know it worked when** | `databricks bundle validate --strict` and `plan` succeed, and `deploy` creates the dev resources. |
# MAGIC > | 🛟 **If it fails** | `validate` rejecting `streaming_mode` means your CLI is older than 1.24 or doesn't accept MBM for a Delta source: use the `table_trigger` fallback shown in the generated file. |
# MAGIC
# MAGIC Labs 1–3 built everything from a notebook: the right way to prototype. To ship it, the same definitions go into a **GitHub repo** as a **Declarative Automation Bundle**. The platform side (targets, workflows, prod protections) comes from this project's `cicd_starter/` folder, set up once (its README lists the steps), so you only add your work:
# MAGIC
# MAGIC | Path in the repo | Who owns it | What's in it |
# MAGIC |---|---|---|
# MAGIC | `databricks.yml`, `.github/` | Platform / DevOps (from `cicd_starter/`, set up once) | dev and prod targets, the plan-on-PR and deploy-on-merge workflows, prod protections |
# MAGIC | `resources/fraud_streaming.yml` | **You** (this lab) | The 13 Feature Views on the silver table, and their online materialization (refreshed when the table changes) |
# MAGIC | `resources/train_and_serve.yml` + `src/` | **You** | A serverless job that trains on the Feature Views (Lab 3's code), registers the model as `champion`, and rolls it onto the serving endpoint |
# MAGIC
# MAGIC ### Before you start
# MAGIC 1. Create a GitHub repo from `cicd_starter/` (see its README), then in the workspace **Create → Git folder** pointing at it. Create a branch, for example `<your-name>-fraud-model`.
# MAGIC 2. Set the `git_folder` widget in `00_Config` to that folder's path (blank means `/Workspace/Users/<you>/rtml-realtime-ml`) and re-run `00_Config`.
# MAGIC 3. No GitHub yet? You can still do this lab in a plain workspace folder: the cell writes a dev-only `databricks.yml` when there isn't one. Skip Lab 6.
# MAGIC
# MAGIC > 💡 **Same refresh policy as the notebook.** In Lab 2 you materialized with `StreamingMode()` (a continuous pipeline, tens of seconds). The bundle declares the same thing with `streaming_mode: STREAMING_MODE_TYPE_MBM`, so the online store keeps following `transactions_silver` as the SDP commits. The bundle docs list MBM for Kinesis sources only: if validation rejects it for a Delta source, the fallback is a **table trigger** (refresh on table change, at most every 5 minutes), which is not continuous. That's the freshness trade-off to discuss with the customer, and the reason a real Kafka `StreamSource` (RTM, ~200 ms) still wins for sub-second needs.
# MAGIC
# MAGIC <div style="border-left:6px solid #dc2626; background:#fef2f2; color:#b91c1c; padding:10px 14px; border-radius:6px;"><b>Workshop latency, not production latency.</b> "Tens of seconds" is a property of this file + change data feed path. Real event streams on a Kafka <code>StreamSource</code> reach a <a href="https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/">p99 end-to-end latency of about 200 ms</a>.</div>

# COMMAND ----------

# DBTITLE 1,Write the bundle content into your Git folder and create the dev schema
import os

SHIPPED_FEATURES = list(STREAM_FEATURES)

# ---------- resources/fraud_streaming.yml: the streaming Feature Views from Lab 2 ----------
FUNCTION_KEYS = {"count": "count_function", "sum": "sum", "avg": "avg", "max": "max", "min": "min", "std": "stddev_pop"}
streaming_yml = "resources:\n  features:\n"
for name, (agg, field, window) in STREAM_FEATURES.items():
    secs = int(window.total_seconds())
    streaming_yml += f"""    {name}:
      full_name: ${{var.catalog}}.${{var.schema}}.{name}
      description: {agg.capitalize()} of {field} per customer over a rolling {secs // 60} minutes, from the SDP silver table
      source:
        delta_table_source:
          full_name: ${{var.source_table}}
      function:
        aggregation_function:
          {FUNCTION_KEYS[agg]}:
            input: {field}
          time_window:
            rolling:
              window_duration: {secs}s
      entities:
        - name: customer_id
      timeseries_column:
        name: transaction_timestamp

"""
streaming_yml += "  materialization_sets:\n    fraud_stream_online:\n      materialized_features:\n"
for name in STREAM_FEATURES:
    streaming_yml += f"""        - feature_name: ${{resources.features.{name}.full_name}}
          online_store_config:
            online_store_name: ${{var.online_store}}
            catalog_name: ${{var.catalog}}
            schema_name: ${{var.schema}}
            table_name_prefix: fraud_stream_online
          streaming_mode:
            mode: STREAMING_MODE_TYPE_MBM
          # Continuous, same as Step 2c: the API reports the notebook's StreamingMode() on this Delta source as
          # STREAMING_MODE_TYPE_MBM (micro-batch). The bundle docs only list MBM for Kinesis, so if `bundle validate`
          # or `plan` rejects it for a Delta source, fall back to a table trigger (refresh on table change, at most
          # every 5 minutes, so NOT continuous):
          # table_trigger:
          #   min_time_between_triggers: 300s
"""

# ---------- resources/train_and_serve.yml: Lab 3 as a serverless job ----------
train_job_yml = f'''resources:
  jobs:
    train_and_serve:
      name: rtml-fraud-train-and-serve
      tasks:
        - task_key: train
          environment_key: ml
          spark_python_task:
            python_file: ../src/train_and_register.py
            parameters:
              - --catalog=${{var.catalog}}
              - --schema=${{var.schema}}
              - --source_table=${{var.source_table}}
              - --features={",".join(SHIPPED_FEATURES)}
        - task_key: serve
          depends_on:
            - task_key: train
          environment_key: ml
          spark_python_task:
            python_file: ../src/deploy_endpoint.py
            parameters:
              - --catalog=${{var.catalog}}
              - --schema=${{var.schema}}
              - --endpoint_name=${{var.endpoint_name}}
      environments:
        - environment_key: ml
          spec:
            environment_version: "4"
            dependencies:
              - databricks-feature-engineering
              - xgboost
              - scikit-learn
              - mlflow
'''

SRC_TRAIN = '''# Train, register, and promote the fraud model from the bundle's Feature Views.
# Runs as the "train" task of the train_and_serve job. Same logic as Lab 3 of the workshop.
import argparse
import mlflow
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from mlflow.tracking import MlflowClient
from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import RequestSource, FieldDefinition, ScalarDataType, ColumnSelection
from sklearn.preprocessing import FunctionTransformer
from sklearn.pipeline import Pipeline
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score
from xgboost import XGBClassifier

p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--source_table", "--features"]:
    p.add_argument(arg, required=True)
a = p.parse_args()

spark = SparkSession.builder.getOrCreate()
fe = FeatureEngineeringClient()
mlflow.set_registry_uri("databricks-uc")
me = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{me}/rtml_fraud_train_and_serve")
model_name = f"{a.catalog}.{a.schema}.fraud_detection_model"

stream_names = [n for n in a.features.split(",") if n]
stream_features = [fe.get_feature(full_name=f"{a.catalog}.{a.schema}.{n}") for n in stream_names]

# Serving passes the model only declared features, so the request-time values are RequestSource features
REQUEST_FEATURE_NAMES = ["transaction_amount", "is_online"]
request_source = RequestSource(schema=[
    FieldDefinition(name="transaction_amount", data_type=ScalarDataType.DOUBLE),
    FieldDefinition(name="is_online", data_type=ScalarDataType.INTEGER),
])
request_features = []
for n in REQUEST_FEATURE_NAMES:
    try:
        request_features.append(fe.get_feature(full_name=f"{a.catalog}.{a.schema}.{n}"))
    except Exception:
        request_features.append(fe.create_feature(catalog_name=a.catalog, schema_name=a.schema, name=n,
                                                  source=request_source, function=ColumnSelection(n)))

labeled_df = spark.table(a.source_table).select(
    "customer_id", "transaction_timestamp", "transaction_amount",
    F.col("is_online").cast("int").alias("is_online"), "is_fraud",
)
training_set = fe.create_training_set(df=labeled_df, features=request_features + stream_features, label="is_fraud")
pdf = training_set.load_df().toPandas()

X, y = pdf.drop(columns=["is_fraud"]), pdf["is_fraud"]
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
MODEL_COLS = REQUEST_FEATURE_NAMES + stream_names

def select_model_columns(df):
    return df[MODEL_COLS].astype("float64")

model = Pipeline([
    ("select", FunctionTransformer(select_model_columns)),
    ("xgb", XGBClassifier(
        n_estimators=200, max_depth=5, learning_rate=0.1, eval_metric="logloss",
        scale_pos_weight=(y_train == 0).sum() / max((y_train == 1).sum(), 1),
    )),
])

with mlflow.start_run(run_name="train_and_serve"):
    model.fit(X_train, y_train)
    auc = roc_auc_score(y_test, model.predict_proba(X_test)[:, 1])
    mlflow.log_metric("auc_roc", auc)
    fe.log_model(model=model, artifact_path="fraud_model", flavor=mlflow.sklearn,
                 training_set=training_set, registered_model_name=model_name,
                 pyfunc_predict_fn="predict_proba")

client = MlflowClient()
version = max(int(v.version) for v in client.search_model_versions(f"name='{model_name}'"))
client.set_registered_model_alias(model_name, "champion", str(version))
print(f"Registered {model_name} v{version} as champion | AUC-ROC {auc:.3f}")
'''

SRC_DEPLOY = '''# Roll the champion model onto the serving endpoint.
# Runs as the "serve" task of the train_and_serve job, after "train".
import argparse
from datetime import timedelta
import mlflow
from mlflow.tracking import MlflowClient
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput

p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--endpoint_name"]:
    p.add_argument(arg, required=True)
a = p.parse_args()

mlflow.set_registry_uri("databricks-uc")
model_name = f"{a.catalog}.{a.schema}.fraud_detection_model"
version = MlflowClient().get_model_version_by_alias(model_name, "champion").version

w = WorkspaceClient()
served = [ServedEntityInput(entity_name=model_name, entity_version=str(version),
                            workload_size="Small", scale_to_zero_enabled=True)]
if a.endpoint_name in [e.name for e in w.serving_endpoints.list()]:
    w.serving_endpoints.update_config_and_wait(name=a.endpoint_name, served_entities=served,
                                               timeout=timedelta(minutes=40))
else:
    w.serving_endpoints.create_and_wait(name=a.endpoint_name,
                                        config=EndpointCoreConfigInput(served_entities=served),
                                        timeout=timedelta(minutes=40))
print(f"Endpoint {a.endpoint_name} is serving {model_name} v{version}")
'''

DEV_ONLY_DBYML = '''# Fallback written by the workshop notebook because this folder has no databricks.yml.
# Dev only: Lab 6 (ship to prod) needs the team repo the platform team prepared.
bundle:
  name: rtml-realtime-ml
  engine: direct
include:
  - resources/*.yml
variables:
  catalog:
    description: catalog
  schema:
    description: schema
  source_table:
    description: source_table
  online_store:
    description: online_store
  endpoint_name:
    description: endpoint_name
targets:
  dev:
    mode: development
    default: true
    variables:
      schema: features_${workspace.current_user.short_name}
      endpoint_name: rtml-fraud-dev-${workspace.current_user.short_name}
'''

def write(rel, text):
    path = f"{GIT_FOLDER}/{rel}"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)
    print(f"   ✍️ {rel}")

os.makedirs(GIT_FOLDER, exist_ok=True)
has_team_config = os.path.exists(f"{GIT_FOLDER}/databricks.yml")
if not has_team_config:
    print("⚠️ No databricks.yml in GIT_FOLDER: is this the team repo? Writing a dev-only fallback. Lab 6 won't work without the team repo.")
    write("databricks.yml", DEV_ONLY_DBYML)

write("resources/fraud_streaming.yml", streaming_yml)
for stale in ["resources/fraud_features.yml"]:            # batch Feature Views are no longer part of the workshop
    if os.path.exists(f"{GIT_FOLDER}/{stale}"):
        os.remove(f"{GIT_FOLDER}/{stale}")
write("resources/train_and_serve.yml", train_job_yml)
write("src/train_and_register.py", SRC_TRAIN)
write("src/deploy_endpoint.py", SRC_DEPLOY)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{DEV_SCHEMA}`")   # each developer creates their dev schema once

dev_vars = {"catalog": catalog_name, "source_table": SOURCE_TABLE, "online_store": ONLINE_STORE_NAME}
print(f"\n✅ Bundle content written to {GIT_FOLDER} | ships: {', '.join(SHIPPED_FEATURES)} + train_and_serve job")
print(f"✅ Dev schema ready: {catalog_name}.{DEV_SCHEMA}\n")
print("👉 Web terminal commands for Step 4b:\n")
print(f"cd {GIT_FOLDER}")
for k, v in dev_vars.items():
    print(f"export BUNDLE_VAR_{k}={v}")
print("databricks bundle validate --target dev --strict\ndatabricks bundle plan --target dev\ndatabricks bundle deploy --target dev")

# COMMAND ----------

# MAGIC %md
# MAGIC **Teaching points** (open the files in your Git folder):
# MAGIC - **Same definitions as the notebook.** Each Feature View matches Lab 2 exactly: source table (`delta_table_source`), aggregation, rolling window, entity (`customer_id`), timeseries column (`transaction_timestamp`). Durations are seconds: `60s` = 1 minute, `600s` = 10 minutes, `3600s` = 1 hour, `86400s` = 24 hours.
# MAGIC - **One materialization set, online only, continuous.** All 13 features use `streaming_mode: STREAMING_MODE_TYPE_MBM`: one streaming pipeline reads the silver table's change feed and writes the online store as the SDP commits. That's the bundle's equivalent of the notebook's `StreamingMode()`. There's no offline copy: training computes from the silver table's history.
# MAGIC - **References, not names.** The set points at `${resources.features.<key>.full_name}`, so the bundle creates and destroys things in the right order.
# MAGIC - **The model ships too.** `train_and_serve` is Lab 3 as a serverless job: train on the Feature Views, log with lineage, set alias `champion`, then create or update the endpoint. On merge, the deploy workflow runs it.
# MAGIC - **What the bundle references but doesn't create:** the online store and the silver table `source_table`, which doubles as the training labels. The ingestion bundle (`ingestion/`) or the customer's own transaction pipeline produces it; the platform team sets up the prod copy.
# MAGIC
# MAGIC ### Step 4b: Validate, plan, and deploy to dev
# MAGIC Open the **web terminal** and paste the commands the cell printed. They set your dev values (catalog, silver table, online store) as `BUNDLE_VAR_*` environment variables, then:
# MAGIC
# MAGIC ```bash
# MAGIC databricks bundle validate --target dev --strict   # unknown fields are only warnings without --strict, and their values are dropped
# MAGIC databricks bundle plan --target dev                # first deploy: create for each Feature View, the set, and the job
# MAGIC databricks bundle deploy --target dev              # into features_<your_short_name>, never rtml_workshop
# MAGIC ```
# MAGIC
# MAGIC Optional, if time allows: `databricks bundle run train_and_serve --target dev` trains in dev and deploys a dev endpoint (`rtml-fraud-dev-<you>`).
# MAGIC
# MAGIC > 🚨 You only ever deploy **dev**. Prod is deployed by the workflow when your PR merges (Lab 6). The dev streaming pipeline runs continuously and bills while it runs, so Cleanup destroys it.
# MAGIC
# MAGIC By now the Lab 3 endpoint should be close to ready.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧪 Lab 5: Query the Endpoint
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Score transactions through the endpoint. |
# MAGIC > | ⏱️ **Time** | ~10 minutes |
# MAGIC > | ✅ **You'll know it worked when** | Two predictions come back; the risky one (large, online, a customer with fraud history) has a higher fraud probability. |
# MAGIC > | 🛟 **If it fails** | *Endpoint not ready*: wait; it needs 5–7 minutes after Lab 3. *Feature values missing*: the online materialization hasn't produced them yet (give it a minute). |
# MAGIC
# MAGIC The caller sends only the **customer ID, the transaction timestamp, and the request fields** (`transaction_amount`, `is_online`). The endpoint looks up the 13 live streaming features (`txn_count_*`, `amount_sum_*`, `amount_avg_*`, `amount_max_*`, `amount_std_*`) from the online store and returns a fraud score.
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt:**
# MAGIC > ```
# MAGIC > Wait until the serving endpoint <endpoint_name> is ready. Then send two
# MAGIC > transactions: a typical one for a customer with no fraud history, and a large
# MAGIC > online transaction for a customer with fraud history. Each needs customer_id,
# MAGIC > transaction_timestamp, transaction_amount, and is_online. Show the predictions.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,Wait for the endpoint, then query it
from datetime import datetime, timezone

def wait_for_endpoint(name, timeout_min=20):
    start = time.time()
    while True:
        state = w.serving_endpoints.get(name).state
        ready, updating = str(state.ready), str(state.config_update)
        if "NOT_READY" not in ready and "IN_PROGRESS" not in updating:
            print(f"✅ Endpoint '{name}' is ready")
            return
        if "FAILED" in updating:
            raise RuntimeError(f"Endpoint update failed: {state}")
        if time.time() - start > timeout_min * 60:
            raise TimeoutError(f"Endpoint '{name}' not ready after {timeout_min} min")
        print(f"   ⏳ {ready} / {updating} ... checking again in 20s")
        time.sleep(20)

wait_for_endpoint(ENDPOINT_NAME)

# Pick real customers from the data: one with fraud history, one without
fraud_cust = spark.table(SOURCE_TABLE).filter("is_fraud = 1").select("customer_id").first()[0]
clean_cust = (spark.table(SOURCE_TABLE).groupBy("customer_id").agg(F.max("is_fraud").alias("f"))
              .filter("f = 0").select("customer_id").first()[0])
now = datetime.now(timezone.utc).isoformat()

records = [
    {"customer_id": clean_cust, "transaction_timestamp": now, "transaction_amount": 42.50,  "is_online": 0},
    {"customer_id": fraud_cust, "transaction_timestamp": now, "transaction_amount": 1999.99, "is_online": 1},
]
resp = w.serving_endpoints.query(name=ENDPOINT_NAME, dataframe_records=records)
for r, p in zip(records, resp.predictions):
    print(f"{r['customer_id']:>10} | ${r['transaction_amount']:>8,.2f} | online={r['is_online']} → prediction: {p}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚡ Lab 5b: Watch a card-testing burst move the features and the fraud score
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | See a card-testing burst change the live features and the fraud score. |
# MAGIC > | ⏱️ **Time** | ~10 minutes |
# MAGIC > | ✅ **You'll know it worked when** | The features move within seconds of the burst file landing, and the *after* snapshot has a higher fraud score. |
# MAGIC > | 🛟 **If it fails** | Features don't move: is the SDP running, and is the streaming materialization started (Step 2c)? No live rows: the generator's run may be over (re-run S2). |
# MAGIC
# MAGIC 1. **Before:** pick a customer with no fraud history and read their live features and fraud score.
# MAGIC 2. **Live traffic:** confirm the generator Job's files are flowing through the SDP into the silver table.
# MAGIC 3. **Burst:** drop a file with 12 high-value online transactions for that customer (card testing) into the landing Volume.
# MAGIC 4. **After:** poll until the features move, and read the end-to-end delay. `txn_count_10m` and `amount_sum_10m` jump within tens of seconds of the file landing (file → Auto Loader → silver commit → change feed → online store), and `txn_count_1h` rises with them. The fraud score rises because the model learned short-window velocity from the planted bursts.
# MAGIC 5. **Trace it:** a query shows the burst in `transactions_silver` with its ingestion delay.
# MAGIC
# MAGIC <div style="border-left:6px solid #dc2626; background:#fef2f2; color:#b91c1c; padding:10px 14px; border-radius:6px;"><b>Workshop latency, not production latency.</b> The delay you'll read here is seconds because of the file + change data feed path. Real event streams on a Kafka <code>StreamSource</code> reach a <a href="https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/">p99 end-to-end latency of about 200 ms</a>.</div>
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt:**
# MAGIC > ```
# MAGIC > For a customer with no fraud history, query the feature serving endpoint
# MAGIC > <feature_endpoint_name> and the model endpoint <endpoint_name>. Then send 12
# MAGIC > high-value online transactions for that customer through publish(), wait until
# MAGIC > the features change (at most 2 minutes), and query both endpoints again. Show
# MAGIC > before and after side by side.
# MAGIC > ```

# COMMAND ----------

# DBTITLE 1,5b-1: Pick a demo customer and take a 'before' snapshot
assert globals().get("stream_features"), "Run Lab 2 (Steps 2b and 2c) first."
wait_for_endpoint(FEATURE_ENDPOINT_NAME)

demo_cust = (spark.table(SOURCE_TABLE).groupBy("customer_id").agg(F.max("is_fraud").alias("f"))
             .filter("f = 0").orderBy(F.rand()).select("customer_id").first()[0])

def invoke(endpoint, records):
    """Raw REST call, so feature serving ('outputs') and model serving ('predictions') responses both come back as-is."""
    return w.api_client.do("POST", f"/serving-endpoints/{endpoint}/invocations", body={"dataframe_records": records})

def snapshot(label):
    feats = invoke(FEATURE_ENDPOINT_NAME, [{"customer_id": demo_cust}])
    rec = {"customer_id": demo_cust, "transaction_timestamp": datetime.now(timezone.utc).isoformat(),
           "transaction_amount": 1500.0, "is_online": 1}
    score = invoke(ENDPOINT_NAME, [rec]).get("predictions", [None])
    live = (feats.get("outputs") or [{}])[0]
    out = {"when": label, "customer_id": demo_cust, **live, "fraud_prediction": str(score[0])}
    print(out)
    return out

before = snapshot("before")

# COMMAND ----------

# DBTITLE 1,5b-2: Confirm the live feed is flowing (generator Job -> SDP -> silver)
recent = spark.sql(f"""
    SELECT count(*) AS rows_last_minute, max(transaction_timestamp) AS latest_event, max(ingested_at) AS latest_ingested
    FROM {SILVER_TABLE}
    WHERE record_source = 'stream' AND ingested_at >= current_timestamp() - INTERVAL 1 MINUTE
""").first()
print(f"Last minute in silver: {recent['rows_last_minute']} rows (expected ~{60 // GENERATOR_INTERVAL_S * GENERATOR_TXNS_PER_FILE} with the generator running)")
if recent["rows_last_minute"] == 0:
    print("⚠️ No live rows. The generator's 2 hours may be over, or the pipeline is stopped. Re-run S2, or use the notebook fallback:")
    print("   run_traffic(minutes=2)   # writes normal traffic to the landing Volume yourself")

# COMMAND ----------

# DBTITLE 1,5b-3: Drop a card-testing burst into the Volume, wait for the features to move, take an 'after' snapshot
def live_features():
    """The raw streaming feature values for the demo customer (without the key)."""
    out = (invoke(FEATURE_ENDPOINT_NAME, [{"customer_id": demo_cust}]).get("outputs") or [{}])[0]
    return {k: v for k, v in out.items() if k != "customer_id"}

baseline = live_features()
sent = publish(make_transactions(12, customer_id=demo_cust, burst=True))
print(f"💳 Dropped a file with a {sent}-transaction card-testing burst for {demo_cust} into {LANDING_PATH}")

t0 = time.time()
while time.time() - t0 < 120:
    if live_features() != baseline:
        print(f"⚡ Features moved {time.time() - t0:.0f}s after the file landed: {baseline} → {live_features()}")
        break
    time.sleep(5)
else:
    print("⏳ Features haven't moved after 2 minutes. Check S3/S4 (is the pipeline running?) and the streaming materialization (Step 2c).")

after = snapshot("after")
import pandas as pd
display(pd.DataFrame([before, after]))

# COMMAND ----------

# DBTITLE 1,5b-4: Trace the burst in the silver table
# Where the burst landed: the table the streaming features read from (event time vs. when the SDP ingested it)
display(spark.sql(f"""
    SELECT record_source, count(*) AS records, max(transaction_timestamp) AS latest_event, max(ingested_at) AS latest_ingested,
           round(avg(unix_millis(ingested_at) - unix_millis(transaction_timestamp)) / 1000, 1) AS avg_ingest_delay_s
    FROM {SILVER_TABLE}
    WHERE customer_id = '{demo_cust}' AND transaction_timestamp >= current_timestamp() - INTERVAL 10 MINUTES
    GROUP BY record_source
"""))
# Pass: 12+ recent 'stream' rows for the demo customer, matching the jump in txn_count_10m.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📏 Lab 5c: Measure the lag, hop by hop
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Find out where the seconds go between an event and the online store. |
# MAGIC > | ⏱️ **Time** | ~5 minutes |
# MAGIC > | ✅ **You'll know it worked when** | A table with the median and 95th-percentile delay of each hop, measured on the live feed. |
# MAGIC > | 🛟 **If it fails** | No rows: the generator or the SDP isn't running (re-run S2). A parse error on the file name: the files weren't written by this project's generator. |
# MAGIC
# MAGIC <div style="border-left:6px solid #dc2626; background:#fef2f2; color:#b91c1c; padding:10px 14px; border-radius:6px;"><b>Workshop latency, not production latency.</b> Every hop below is measured on this workshop's Kafka-free path (files &rarr; Auto Loader &rarr; pipeline &rarr; Delta change data feed &rarr; micro-batch materialization), so expect seconds. Real event streams on a Kafka <code>StreamSource</code> reach a <a href="https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/">p99 end-to-end latency of about 200 ms</a>.</div>
# MAGIC
# MAGIC Every file the generator writes carries its own **write time in the file name** (`txns_<UTC timestamp>_<id>.json`). Combined with the event time inside the file and the pipeline's ingestion time, that gives you the delay of each hop with plain SQL:
# MAGIC
# MAGIC | Hop | From → to |
# MAGIC |---|---|
# MAGIC | Event → file | `transaction_timestamp` (inside the file) → the write time in the file name (generator) |
# MAGIC | File → silver | file write time → `_ingested_at` (Auto Loader + the two SDP flows) |
# MAGIC | Event → silver | the two above, added |
# MAGIC
# MAGIC The **last hop**, silver → Lakebase (the Feature Views' streaming materialization), is measured on the Lakebase rows themselves (`commit_time - event_time`). The monitor app in the next lab charts it live, and Lab 5b already showed the whole path (file → value in the endpoint).

# COMMAND ----------

# DBTITLE 1,5c: Delay of each hop (last 5 minutes of the live feed)
spark.conf.set("spark.sql.session.timeZone", "UTC")   # the file names carry UTC timestamps
hops = spark.sql(f"""
    WITH b AS (
        SELECT CAST(transaction_timestamp AS TIMESTAMP) AS event_ts,
               to_timestamp(regexp_extract(_source_file, 'txns_([0-9]{{8}}T[0-9]{{12}})', 1), "yyyyMMdd'T'HHmmssSSSSSS") AS file_ts,
               _ingested_at AS ingested_ts
        FROM {RAW_TABLE}
        WHERE _ingested_at >= current_timestamp() - INTERVAL 5 MINUTES
          AND _source_file RLIKE 'txns_[0-9]{{8}}T[0-9]{{12}}'
    ),
    d AS (
        SELECT (unix_millis(file_ts) - unix_millis(event_ts)) / 1000 AS event_to_file_s,
               (unix_millis(ingested_ts) - unix_millis(file_ts)) / 1000 AS file_to_silver_s,
               (unix_millis(ingested_ts) - unix_millis(event_ts)) / 1000 AS event_to_silver_s
        FROM b
    )
    SELECT count(*) AS events,
           round(percentile_approx(event_to_file_s, 0.5), 2)   AS event_to_file_p50,   round(percentile_approx(event_to_file_s, 0.95), 2)   AS event_to_file_p95,
           round(percentile_approx(file_to_silver_s, 0.5), 2)  AS file_to_silver_p50,  round(percentile_approx(file_to_silver_s, 0.95), 2)  AS file_to_silver_p95,
           round(percentile_approx(event_to_silver_s, 0.5), 2) AS event_to_silver_p50, round(percentile_approx(event_to_silver_s, 0.95), 2) AS event_to_silver_p95
    FROM d
""")
display(hops)
# Typical result with the default settings: event -> file ~0.5 s, file -> silver ~2 s, event -> silver ~2.5 s.
# Then the streaming materialization adds ~6 s (a managed micro-batch every ~5 s), so event -> Lakebase is ~9 s.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Lab 5d: Deploy the live monitor app
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Deploy a Databricks App that charts the Lakebase online store updating in real time and lets you score transactions. |
# MAGIC > | ⏱️ **Time** | ~5 minutes |
# MAGIC > | ✅ **You'll know it worked when** | The cell prints a link. The page shows rows arriving in Lakebase every second, the sync lag, and a scoring form. |
# MAGIC > | 🛟 **If it fails** | *No Postgres database named …*: finish Step 2c first (it creates the online tables). *Not allowed to grant*: run the cell as the person who created the online store. The page looks empty when the SDP or the generator isn't running. |
# MAGIC
# MAGIC The app (`app/`, FastAPI + Chart.js) runs as its own service principal and shows:
# MAGIC - **Lakebase updates, live:** row upserts per 10 s (new events vs. windows moving forward), the sync lag (`commit_time - event_time`), the age of the newest commit, and the latest writes.
# MAGIC - **Model simulator:** pick a customer, set an amount and online/offline, and score. The app looks the live features up through the feature endpoint and calls the model endpoint.
# MAGIC - **Card-testing burst:** one click drops 12 high-value online transactions for that customer into the landing Volume, then shows how many seconds it takes to appear in Lakebase and how the score moves.
# MAGIC
# MAGIC `app/deploy_app.py` does everything: uploads the app, creates it with its resources (both serving endpoints, the Lakebase database, the landing Volume), deploys it, and grants its service principal read access to the online tables. Run it again to redeploy.
# MAGIC
# MAGIC > 💡 **Step-by-step Genie prompt:** none. Deploying an app creates a service principal and grants, so the cell does it deterministically.

# COMMAND ----------

# DBTITLE 1,5d: Deploy the monitor app
import subprocess, sys
assert REPO_ROOT, "Open this notebook from the repo (a Git folder), so the app/ folder is next to notebooks/."
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "psycopg[binary]>=3.2"], check=True)   # used for the one-time grant
sys.path.insert(0, f"{REPO_ROOT}/app")
from deploy_app import deploy_app

APP_URL = deploy_app(
    app_name=APP_NAME, catalog=catalog_name, schema=schema_name, volume=LANDING_VOLUME,
    online_store=ONLINE_STORE_NAME, model_endpoint=ENDPOINT_NAME, feature_endpoint=FEATURE_ENDPOINT_NAME,
    # For the app's Feature store and Architecture tabs: the feature list, and what to link to
    stream_features=STREAM_FEATURES, pipeline_name=PIPELINE_NAME, job_names=[GENERATOR_JOB_NAME],
)
displayHTML(f'<a href="{APP_URL}" target="_blank" style="font-size:18px">▶ Open the live monitor</a>')

# COMMAND ----------

# MAGIC %md
# MAGIC ### ✅ Built and tested
# MAGIC You have an online store, 13 streaming Feature Views on a file-fed silver table updated within tens of seconds, a model trained on their history with lineage, a live endpoint doing automatic feature lookup, and all of it written into your Git folder as a bundle. Now ship it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🚀 Lab 6: Ship it to production with one pull request
# MAGIC
# MAGIC > | | |
# MAGIC > |---|---|
# MAGIC > | 🎯 **Goal** | Ship everything with one pull request through CI/CD. **Optional:** needs a GitHub repo built from `cicd_starter/`. |
# MAGIC > | ⏱️ **Time** | ~15 minutes plus the prod job run. **No Genie prompt** |
# MAGIC > | ✅ **You'll know it worked when** | The PR plan lists a `create` for each Feature View, the materialization set and the job; after merge the prod endpoint answers. |
# MAGIC > | 🛟 **If it fails** | Plan fails on a protected resource: see *Changing it later* below. Workflows can't authenticate: re-check the secrets and service principals in `cicd_starter/README.md`. |
# MAGIC
# MAGIC Everything you built is now files in your branch. One pull request ships all of it: the Feature Views, their online materialization, the training job, and the serving endpoint. The pipeline comes from `cicd_starter/` (one-time setup, see its README), so day to day nothing here needs admin rights.
# MAGIC
# MAGIC | When | What happens | Runs as |
# MAGIC |---|---|---|
# MAGIC | You open the PR | **Plan feature changes**: validate, plan against prod, and fail if the plan would drop materialized data. Nothing deploys, nothing bills. | Planning service principal (read-only) |
# MAGIC | A reviewer approves and merges | **Deploy feature changes**: re-plan the merged code, wait for the `prod` approver (if required), deploy exactly that plan, then run `train_and_serve` | Deploying service principal |
# MAGIC | The job finishes | Prod Feature Views are refreshing the online store (on table change), the model is registered as `champion`, and the prod endpoint serves it | Deploying service principal |
# MAGIC
# MAGIC ### Steps
# MAGIC 1. **Commit and push** from the Git folder (the Git dialog): your `resources/` and `src/` changes on your branch.
# MAGIC 2. **Open a pull request** to `main` on GitHub. Watch **Plan feature changes**: the plan lists `create` for each Feature View, the materialization set, and the job.
# MAGIC 3. **Get it reviewed and merged.** CODEOWNERS (in `cicd_starter/.github/`) routes `resources/` and `src/` to the reviewers you name there.
# MAGIC 4. **Approve the deploy** in the `prod` environment if your team requires it. The approver can download the `feature-plan` artifact first.
# MAGIC 5. **Watch Deploy feature changes** finish, including **Train, register, and serve the model**. Then run the next two cells.
# MAGIC
# MAGIC > 💡 **One PR per use case.** In a group workshop, everyone opens a PR (each gets its own plan), and one is merged. A second merged PR with the same Feature View names would be an update to the same prod resources.
# MAGIC
# MAGIC > 🚨 **Changing it later:** an in-place change (for example a description) plans as an update. Adding a Feature View to an existing materialization set **recreates the whole set**, and the PR's plan check fails it on purpose. Remove `prevent_destroy` for that set in its own PR first. (Turn these prod protections on right after the first PR merges.)

# COMMAND ----------

# DBTITLE 1,6-1: List everything this pull request ships
# What this PR ships: every resource your branch adds, read from the files themselves
import yaml, glob
for path in sorted(glob.glob(f"{GIT_FOLDER}/resources/*.yml")):
    res = (yaml.safe_load(open(path)) or {}).get("resources", {})
    for kind, items in res.items():
        for key in items:
            print(f"{os.path.basename(path):<28} {kind:<22} {key}")
for path in sorted(glob.glob(f"{GIT_FOLDER}/src/*.py")):
    print(f"{'src/' + os.path.basename(path):<28} {'code':<22} (used by train_and_serve)")

# COMMAND ----------

# DBTITLE 1,6-2: Query the production endpoint
# Run after Deploy feature changes succeeds. If prod is a different workspace, run this cell there.
wait_for_endpoint(PROD_ENDPOINT)
records = [
    {"customer_id": clean_cust, "transaction_timestamp": datetime.now(timezone.utc).isoformat(), "transaction_amount": 42.50,  "is_online": 0},
    {"customer_id": fraud_cust, "transaction_timestamp": datetime.now(timezone.utc).isoformat(), "transaction_amount": 1999.99, "is_online": 1},
]
resp = w.serving_endpoints.query(name=PROD_ENDPOINT, dataframe_records=records)
for r, p in zip(records, resp.predictions):
    print(f"PROD | {r['customer_id']:>10} | ${r['transaction_amount']:>8,.2f} → prediction: {p}")
# Missing feature values right after the first deploy mean the first online materialization hasn't finished yet.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Cleanup
# MAGIC
# MAGIC Uncomment and run to remove the **workshop and dev** resources. First run `databricks bundle destroy --target dev` from your Git folder (dev bills on its materialization schedules). **Prod stays running:** it's owned by the deploying service principal and changes only through pull requests.
# MAGIC
# MAGIC **The transaction feed bills while it runs:** the continuous SDP never stops on its own (only the generator Job's loop ends after 2 hours). Cancel the generator, then run `databricks bundle destroy` from the repo's `ingestion/` folder (with the same `BUNDLE_VAR_*` exports as S1). It removes the Job, the pipeline and the Volume. The cell below stops them first, so nothing keeps running while you do.

# COMMAND ----------

# DBTITLE 1,Cleanup
# w.apps.delete(APP_NAME)   # the monitor app (Lab 5d)
# w.serving_endpoints.delete(ENDPOINT_NAME)
# w.serving_endpoints.delete(FEATURE_ENDPOINT_NAME)
# print("✅ Deleted the model and feature serving endpoints")
#
# # The streaming materialization pipeline bills while it runs. Delete the Feature Views (and their materialization) before the store.
# for name in STREAM_FEATURES:
#     try:
#         fe.delete_feature(full_name=f"{catalog_name}.{schema_name}.{name}")
#     except Exception as e:
#         print(f"   ⚠️ {name}: {e}")
#
# # Stop the transaction feed: cancel the generator run(s) and stop the continuous SDP.
# # Then run `databricks bundle destroy` in ingestion/ to remove the Job, pipeline and Volume.
# gen_job = next(iter(w.jobs.list(name=GENERATOR_JOB_NAME)), None)
# if gen_job:
#     for r in w.jobs.list_runs(job_id=gen_job.job_id, active_only=True):
#         w.jobs.cancel_run(r.run_id)
# feed = next((p for p in w.pipelines.list_pipelines() if p.name == PIPELINE_NAME), None)
# if feed:
#     w.pipelines.stop(feed.pipeline_id)
# print("✅ Stopped the generator and the pipeline")
#
# spark.sql(f"DROP TABLE IF EXISTS {HISTORY_TABLE}")   # the SDP's own tables (raw, silver) go away with the pipeline
# fe.delete_online_store(name=ONLINE_STORE_NAME)   # skip if the store is shared or pre-provisioned
# spark.sql(f"DROP SCHEMA IF EXISTS `{catalog_name}`.`{schema_name}` CASCADE")
# spark.sql(f"DROP SCHEMA IF EXISTS `{catalog_name}`.`features_{clean_username}` CASCADE")   # after bundle destroy --target dev
# spark.sql(f"DROP CATALOG IF EXISTS `{catalog_name}` CASCADE")   # ONLY if the workshop created this catalog
# print("✅ Cleanup complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Summary
# MAGIC
# MAGIC | Lab | Component | Ran in background |
# MAGIC |---|---|---|
# MAGIC | 1 | Lakebase online feature store | ✅ During Lab 2 |
# MAGIC | 2 | Transaction feed (generator Job + continuous SDP) and streaming Feature Views on its silver table, materialized online | ✅ Generator Job, SDP, materialization pipeline |
# MAGIC | 3 | Fraud model with feature lineage + serving endpoint | ✅ During Lab 4 |
# MAGIC | 4 | Everything as a bundle, deployed to dev | – |
# MAGIC | 5 | Real-time scoring with automatic feature lookup | – |
# MAGIC | 5b | A card-testing burst moving the live features and the fraud score | – |
# MAGIC | 5c | The lag of every hop, measured with SQL | – |
# MAGIC | 5d | Live monitor app: Lakebase updates in real time and a scoring simulator | ✅ App |
# MAGIC | 6 *(optional)* | One pull request: plan, merge, deploy, train, and serve in prod | ✅ Prod job |
# MAGIC
# MAGIC ### Taking it to your own use case
# MAGIC 1. Pick **one high-value, high-risk model** (fraud, account takeover, ...).
# MAGIC 2. Point the feed at your data: the SDP only needs `customer_id`, `transaction_timestamp`, `transaction_amount`, `is_online` and a label. Edit `STREAM_FEATURES` in `00_Config` to define your features.
# MAGIC 3. Measure latency, freshness, model quality and cost (Lab 5c and the monitor app).
# MAGIC 4. Ship the next model the same way: one pull request.
# MAGIC 5. Need sub-second freshness? Swap the Delta source for a Kafka `StreamSource` (real-time mode).
# MAGIC
# MAGIC ### Resources
# MAGIC
# MAGIC | Resource | Link |
# MAGIC |---|---|
# MAGIC | Feature Views | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views) |
# MAGIC | Train models with Feature Views | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/train-with-declarative-features) |
# MAGIC | Serve Feature Views | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/serve-declarative-features) |
# MAGIC | Manage Feature Views using Declarative Automation Bundles | [docs](https://docs.databricks.com/aws/en/dev-tools/bundles/feature-store-tutorial) |
# MAGIC | CI/CD for Feature Views with GitHub Actions | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/bundles-cicd) |
# MAGIC | Streaming features from a Delta table | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views#streaming-features) |
# MAGIC | Auto Loader | [docs](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/) |
# MAGIC | Lakeflow Spark Declarative Pipelines | [docs](https://docs.databricks.com/aws/en/dlt/) |
# MAGIC | Set up a Stream (Kafka), for sub-second freshness | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams) |
# MAGIC | Materialize Feature Views | [docs](https://docs.databricks.com/aws/en/machine-learning/feature-store/materialized-features) |
# MAGIC | Direct deployment engine | [docs](https://docs.databricks.com/aws/en/dev-tools/bundles/direct) |
# MAGIC | Databricks Apps | [docs](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/) |
# MAGIC | Lakebase | [docs](https://docs.databricks.com/aws/en/oltp/) |