# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Workshop configuration
# MAGIC ### Every name, size and switch of the workshop lives here
# MAGIC
# MAGIC **Run this notebook first**, once, with the widgets at the top of the page. The step-by-step notebook
# MAGIC (`01_Workshop_Step_by_Step`) loads it with `%run ./00_Config`, so you never edit variables anywhere else.
# MAGIC
# MAGIC ### How to use
# MAGIC 1. Open the **widgets** bar above (or *View ▸ Show widgets*) and set at least **`catalog`**.
# MAGIC 2. Run all cells. The last cell checks your environment and prints what the workshop will create.
# MAGIC 3. Open `01_Workshop_Step_by_Step` and follow it. Come back here to change a value, then re-run this notebook **and** the cell that uses it.
# MAGIC
# MAGIC ### Widgets
# MAGIC | Widget | Default | What it controls |
# MAGIC |---|---|---|
# MAGIC | `catalog` | the `catalog` in the repo-root `databricks.yml` (`rtml_<you>` if it isn't set) | Unity Catalog catalog for everything the workshop creates. Change it in `databricks.yml` so the notebooks and the bundle stay in sync. Use an **existing** catalog if you can't run `CREATE CATALOG`. |
# MAGIC | `schema` | `rtml_workshop` | Schema with the history, bronze/silver tables, Feature Views and the model. |
# MAGIC | `resource_suffix` | your user name | Added to every workspace-level name (online store, endpoints, job, pipeline, app) so several people can share a workspace. |
# MAGIC | `online_store_name` | `rtml-<suffix>-store` | Lakebase online store. Set the name of an existing store to reuse it. |
# MAGIC | `generator_minutes` | `120` | How long the generator job keeps writing files. The loop stops by itself. |
# MAGIC | `generator_interval_s` | `1` | Seconds between files. |
# MAGIC | `generator_txns_per_file` | `4` | Average transactions per file. Each file varies randomly by ±`generator_variation_pct`. |
# MAGIC | `generator_variation_pct` | `40` | Random variation of the file size, in percent. |
# MAGIC | `git_folder` | `/Workspace/Users/<you>/rtml-realtime-ml` | Lab 4/6: your Git folder (a clone of the CI/CD repo built from `cicd_starter/`). |
# MAGIC | `prod_endpoint` | `rtml-fraud-prod` | Lab 6: name of the production serving endpoint (must match the `prod` target of the bundle). |
# MAGIC
# MAGIC ### Not a widget: the Feature Views
# MAGIC The 13 streaming features (counts, sums, averages, maxima and a standard deviation over windows from 1 minute to 24 hours)
# MAGIC are defined in the dictionary **`STREAM_FEATURES`** below. Add, remove or change a line and every lab follows,
# MAGIC including the CLI bundles (the notebook prints the matching `BUNDLE_VAR_stream_features` value).
# MAGIC
# MAGIC ### Names the notebooks use
# MAGIC `catalog_name`, `schema_name`, `username`, `clean_username`, `ONLINE_STORE_NAME`, `MODEL_NAME`, `ENDPOINT_NAME`,
# MAGIC `FEATURE_ENDPOINT_NAME`, `APP_NAME`, `HISTORY_TABLE`, `RAW_TABLE`, `SILVER_TABLE`, `LANDING_PATH`, `GENERATOR_JOB_NAME`,
# MAGIC `PIPELINE_NAME`, `GENERATOR_*`, `STREAM_FEATURES`, `GIT_FOLDER`, `DEV_SCHEMA`, `PROD_ENDPOINT`, `REPO_ROOT`.

# COMMAND ----------

# DBTITLE 1,1 · Widgets (edit the values in the widgets bar, not here)
import re
from datetime import timedelta

username = spark.sql("SELECT current_user()").first()[0]
clean_username = username.split("@")[0].replace(".", "_").replace("-", "_")
_default_suffix = re.sub(r"[^a-z0-9]+", "-", username.split("@")[0].lower()).strip("-")[:20]


def _bundle_catalog(target="dev"):
    """The catalog set in the repo-root databricks.yml (targets.<target>.variables.catalog, else variables.catalog.default),
    so the notebooks and `databricks bundle deploy` use the same catalog. None if the file or the value isn't there."""
    nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    if "/notebooks/" not in nb_path:
        return None
    try:
        import yaml
        with open("/Workspace" + nb_path.rsplit("/notebooks/", 1)[0] + "/databricks.yml") as f:
            cfg = yaml.safe_load(f) or {}
    except Exception:
        return None
    value = ((cfg.get("targets") or {}).get(target) or {}).get("variables", {}).get("catalog")
    if value is None:
        value = ((cfg.get("variables") or {}).get("catalog") or {}).get("default")
    if not isinstance(value, str):
        return None
    # Resolve the one substitution the bundle uses in names; anything else is left to the widget
    value = value.replace("${workspace.current_user.short_name}", clean_username)
    return None if "${" in value else value


BUNDLE_CATALOG = _bundle_catalog()
dbutils.widgets.text("catalog", BUNDLE_CATALOG or f"rtml_{clean_username}", "1 · Catalog")
dbutils.widgets.text("schema", "rtml_workshop", "2 · Schema")
dbutils.widgets.text("resource_suffix", _default_suffix, "3 · Resource suffix")
dbutils.widgets.text("online_store_name", "", "4 · Online store (blank = auto)")
dbutils.widgets.text("generator_minutes", "120", "5 · Generator: minutes")
dbutils.widgets.text("generator_interval_s", "1", "6 · Generator: seconds between files")
dbutils.widgets.text("generator_txns_per_file", "4", "7 · Generator: avg transactions per file")
dbutils.widgets.text("generator_variation_pct", "40", "8 · Generator: random variation (%)")
dbutils.widgets.text("git_folder", "", "9 · Git folder for Lab 4/6 (blank = auto)")
dbutils.widgets.text("prod_endpoint", "rtml-fraud-prod", "10 · Production endpoint")

# COMMAND ----------

# DBTITLE 1,2 · Derived names (everything the labs use)
def _w(name):
    return dbutils.widgets.get(name).strip()

catalog_name = _w("catalog")
schema_name = _w("schema")
suffix = re.sub(r"[^a-z0-9]+", "-", _w("resource_suffix").lower()).strip("-") or _default_suffix
dash_username = suffix   # kept for older cells: the suffix used in workspace-level names

# -- Lakebase online feature store (Lab 1) --
ONLINE_STORE_NAME = _w("online_store_name") or f"rtml-{suffix}-store"

# -- Unity Catalog objects --
MODEL_NAME = f"{catalog_name}.{schema_name}.fraud_detection_model"
HISTORY_TABLE = f"{catalog_name}.{schema_name}.transactions_history"   # labeled 90-day history (Step 2a); the SDP copies it into silver once
RAW_TABLE = f"{catalog_name}.{schema_name}.transactions_raw"           # SDP bronze (Auto Loader)
SILVER_TABLE = f"{catalog_name}.{schema_name}.transactions_silver"     # SDP silver: Feature View source and training labels
SOURCE_TABLE = SILVER_TABLE
FEATURE_SPEC_NAME = f"{catalog_name}.{schema_name}.fraud_live_features"

# -- Serving endpoints and the monitor app --
ENDPOINT_NAME = f"rtml-fraud-{suffix}"                  # model endpoint (looks features up by itself)
FEATURE_ENDPOINT_NAME = f"rtml-features-{suffix}"       # feature endpoint (returns the raw live features)
APP_NAME = f"rtml-monitor-{suffix}"[:30]                # app names are limited to 30 characters
PROD_ENDPOINT = _w("prod_endpoint")

# -- Transaction feed: generator Job -> landing Volume -> continuous SDP -> silver (replaces Kafka) --
LANDING_VOLUME = "landing"
LANDING_PATH = f"/Volumes/{catalog_name}/{schema_name}/{LANDING_VOLUME}"
GENERATOR_JOB_NAME = f"rtml-txn-generator-{suffix}"
PIPELINE_NAME = f"rtml-txn-pipeline-{suffix}"
GENERATOR_MINUTES = int(_w("generator_minutes"))
GENERATOR_INTERVAL_S = int(_w("generator_interval_s"))
GENERATOR_TXNS_PER_FILE = int(_w("generator_txns_per_file"))
GENERATOR_VARIATION_PCT = int(_w("generator_variation_pct"))

# -- Where this repo lives in the workspace (the labs read ingestion/, app/ and cicd_starter/ from it) --
_nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = ("/Workspace" + _nb_path.rsplit("/notebooks/", 1)[0]) if "/notebooks/" in _nb_path else None

# -- Lab 4 / 6: bundle in your Git folder --
GIT_FOLDER = _w("git_folder") or f"/Workspace/Users/{username}/rtml-realtime-ml"
DEV_SCHEMA = f"features_{clean_username}"   # the dev target names its schema ${workspace.current_user.short_name}

# -- Streaming Feature Views (Lab 2): name -> (aggregation, input column, rolling window) --
# Keyed per customer on `customer_id`, timestamped by `transaction_timestamp`.
# A window in the ONLINE store is complete one window after materialization starts (the 24 h ones need a day of live
# traffic); training is unaffected: it computes every window from the silver table's full history.
STREAM_FEATURES = {
    "txn_count_1m":   ("count", "transaction_id",     timedelta(minutes=1)),
    "txn_count_10m":  ("count", "transaction_id",     timedelta(minutes=10)),
    "txn_count_1h":   ("count", "transaction_id",     timedelta(hours=1)),
    "txn_count_6h":   ("count", "transaction_id",     timedelta(hours=6)),
    "txn_count_24h":  ("count", "transaction_id",     timedelta(hours=24)),
    "amount_sum_10m": ("sum",   "transaction_amount", timedelta(minutes=10)),
    "amount_sum_1h":  ("sum",   "transaction_amount", timedelta(hours=1)),
    "amount_sum_24h": ("sum",   "transaction_amount", timedelta(hours=24)),
    "amount_avg_1h":  ("avg",   "transaction_amount", timedelta(hours=1)),
    "amount_avg_24h": ("avg",   "transaction_amount", timedelta(hours=24)),
    "amount_max_1h":  ("max",   "transaction_amount", timedelta(hours=1)),
    "amount_max_24h": ("max",   "transaction_amount", timedelta(hours=24)),
    "amount_std_24h": ("std",   "transaction_amount", timedelta(hours=24)),
}


def _window_str(td):
    m = int(td.total_seconds() // 60)
    return f"{m // 1440}d" if m % 1440 == 0 else f"{m // 60}h" if m % 60 == 0 else f"{m}m"


# The same definition in the CLI bundles' format (rtml/ and the Lab 4 bundle read it as BUNDLE_VAR_stream_features)
STREAM_FEATURES_STR = ",".join(f"{n}={a}:{c}:{_window_str(w)}" for n, (a, c, w) in STREAM_FEATURES.items())

# Daily-slide historical profiles: common to the offline-only baseline and combined champion.
BATCH_FEATURES_STR = (
    "txn_count_7d=count:transaction_id:7d:1d,txn_count_30d=count:transaction_id:30d:1d,"
    "amount_avg_30d=avg:transaction_amount:30d:1d,amount_max_30d=max:transaction_amount:30d:1d,"
    "amount_std_30d=std:transaction_amount:30d:1d"
)

# COMMAND ----------

# DBTITLE 1,3 · Preflight checks and summary
import os
import subprocess
from databricks.sdk import WorkspaceClient

_w_client = WorkspaceClient()
problems, notes = [], []

# The whole repo must be next to the notebooks
if not (REPO_ROOT and os.path.isdir(f"{REPO_ROOT}/ingestion") and os.path.isdir(f"{REPO_ROOT}/app")):
    problems.append("This notebook isn't inside the full repo (no `ingestion/` and `app/` next to `notebooks/`). "
                    "Open the repo as a Git folder (Workspace ▸ Create ▸ Git folder) and run the notebooks from there.")
else:
    notes.append(f"Repo found at {REPO_ROOT}.")

# Names that the platform restricts
for label, value in [("catalog", catalog_name), ("schema", schema_name)]:
    if not re.fullmatch(r"[A-Za-z0-9_]+", value or ""):
        problems.append(f"`{label}` = '{value}': use only letters, digits and underscores.")
for label, value in [("online store", ONLINE_STORE_NAME), ("model endpoint", ENDPOINT_NAME),
                     ("feature endpoint", FEATURE_ENDPOINT_NAME), ("app", APP_NAME)]:
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,62}", value):
        problems.append(f"{label} name '{value}': lowercase letters, digits and dashes only.")

# Catalog and schema: reuse if they exist, create if you're allowed to
try:
    spark.sql(f"USE CATALOG `{catalog_name}`")
    notes.append(f"Catalog `{catalog_name}` exists.")
except Exception:
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog_name}`")
        notes.append(f"Created catalog `{catalog_name}`.")
    except Exception as e:
        problems.append(f"Catalog `{catalog_name}` doesn't exist and you can't create it ({str(e)[:120]}). "
                        "Set the `catalog` widget to a catalog you can write to, then re-run.")
if not problems:
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{schema_name}`")
        spark.sql(f"USE `{catalog_name}`.`{schema_name}`")
        notes.append(f"Schema `{catalog_name}.{schema_name}` is ready (it's the notebook's current schema).")
    except Exception as e:
        problems.append(f"Can't create/use schema `{catalog_name}.{schema_name}`: {str(e)[:160]}")

# Libraries the labs need
try:
    from databricks.sdk.version import __version__ as _sdk_version
    if tuple(int(x) for x in _sdk_version.split(".")[:2]) < (0, 81):
        problems.append(f"databricks-sdk {_sdk_version} is too old (0.81 or above is needed). Open the notebook's Environment panel, "
                        "set the base environment to ML v6, add `databricks-feature-engineering` and `databricks-sdk>=0.81.0`, and Apply (Step 0.1).")
    else:
        notes.append(f"databricks-sdk {_sdk_version}.")
except Exception:
    pass

# Libraries the labs import
try:
    import databricks.feature_engineering as _fe
    from databricks.feature_engineering import FeatureEngineeringClient  # noqa: F401
    notes.append(f"databricks-feature-engineering {getattr(_fe, '__version__', '(version unknown)')} available.")
except Exception as e:
    problems.append(f"databricks-feature-engineering isn't importable ({e}). Follow Step 0.1 of the step-by-step "
                    "notebook: base environment ML v6 plus the two dependencies in the Environment panel.")

# Databricks CLI (needed for the bundles in Lab 2 and 4; can live on your laptop instead)
try:
    cli = subprocess.run(["databricks", "--version"], capture_output=True, text=True, timeout=20).stdout.strip()
    notes.append(f"Databricks CLI in this environment: {cli}. Bundles with Feature Views need 1.24.0 or above.")
except Exception:
    notes.append("The Databricks CLI isn't available in this notebook. Run the bundle commands from the web "
                 "terminal or from your laptop (CLI 1.24.0 or above).")

# What already exists with these names? (informational: the labs reuse or update, they don't duplicate)
def _exists(fn):
    try:
        return bool(fn())
    except Exception:
        return False

existing = {
    "online store": _exists(lambda: __import__("databricks.feature_engineering", fromlist=["x"]).FeatureEngineeringClient().get_online_store(name=ONLINE_STORE_NAME)),
    "model endpoint": _exists(lambda: _w_client.serving_endpoints.get(ENDPOINT_NAME)),
    "feature endpoint": _exists(lambda: _w_client.serving_endpoints.get(FEATURE_ENDPOINT_NAME)),
    "generator job": _exists(lambda: list(_w_client.jobs.list(name=GENERATOR_JOB_NAME))),
    "app": _exists(lambda: _w_client.apps.get(APP_NAME)),
}

print("=" * 78)
print(f"👤 User                {username}")
print(f"📦 Catalog.schema      {catalog_name}.{schema_name}")
print(f"🗄️ Online store        {ONLINE_STORE_NAME}")
print(f"🚀 Model endpoint      {ENDPOINT_NAME}")
print(f"🔎 Feature endpoint    {FEATURE_ENDPOINT_NAME}")
print(f"📊 Monitor app         {APP_NAME}")
print(f"⚙️ Generator job       {GENERATOR_JOB_NAME}  ({GENERATOR_MINUTES} min, a file every {GENERATOR_INTERVAL_S} s, "
      f"{GENERATOR_TXNS_PER_FILE} ±{GENERATOR_VARIATION_PCT}% txns)")
print(f"🌊 SDP                 {PIPELINE_NAME}")
print(f"📁 Landing Volume      {LANDING_PATH}")
print(f"🧩 Feature Views       {len(STREAM_FEATURES)}")
print(f"🌿 Git folder          {GIT_FOLDER}")
print(f"📂 Repo                {REPO_ROOT}")
print("=" * 78)
for n in notes:
    print("✅", n)
found = [k for k, v in existing.items() if v]
if found:
    print(f"♻️ Already exist with these names (the labs reuse them): {', '.join(found)}")
for p in problems:
    print("❌", p)
if problems:
    raise RuntimeError("Fix these (change the widgets), then re-run this notebook: " + " | ".join(problems))
print("\n🎉 Configuration OK. Continue with 01_Workshop_Step_by_Step.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using the CLI instead of the notebook?
# MAGIC Run the next cell and copy its output into your terminal. The bundles (`ingestion/`, `rtml/`) and `app/deploy_app.py` read these variables.
# MAGIC The same list, with placeholders, is in `config.env.example` at the root of the repo.

# COMMAND ----------

# DBTITLE 1,4 · The same configuration as shell exports (optional)
print(f"""# --- paste into your terminal ---
export DATABRICKS_CONFIG_PROFILE=<your-profile>      # databricks auth login --host https://<workspace-url> --profile <your-profile>

# ingestion/ bundle
export BUNDLE_VAR_catalog={catalog_name}
export BUNDLE_VAR_schema={schema_name}
export BUNDLE_VAR_volume={LANDING_VOLUME}
export BUNDLE_VAR_job_name={GENERATOR_JOB_NAME}
export BUNDLE_VAR_pipeline_name={PIPELINE_NAME}

# rtml/ bundle (the catalog and schema above are shared)
export BUNDLE_VAR_online_store={ONLINE_STORE_NAME}
export BUNDLE_VAR_endpoint_name={ENDPOINT_NAME}
export BUNDLE_VAR_feature_endpoint_name={FEATURE_ENDPOINT_NAME}
export BUNDLE_VAR_stream_features='{STREAM_FEATURES_STR}'
export BUNDLE_VAR_batch_features='{BATCH_FEATURES_STR}'

# app/deploy_app.py
export APP_NAME={APP_NAME}
export ONLINE_STORE_NAME={ONLINE_STORE_NAME}
""")