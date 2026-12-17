"""Task 3: serving endpoints.

1. Model Serving endpoint for the `champion` model. Because the model was logged with fe.log_model, the endpoint
   looks txn_count_10m / amount_sum_10m / txn_count_1h up in the ONLINE feature store: callers send only the
   customer ID, the timestamp and the request fields (transaction_amount, is_online).
2. Feature Serving endpoint that returns the raw live feature values (used to watch them change).

Before either endpoint is created, it waits until the online tables exist. setup_features.py starts the batch
materialization asynchronously (TableTrigger), so on a first run the batch online table can appear several minutes
after training finishes; an endpoint created before then fails its feature lookups.
"""
import argparse
import hashlib
import time
from datetime import timedelta

import mlflow
from mlflow.tracking import MlflowClient
from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities.feature_serving_endpoint import EndpointCoreConfig, ServedEntity
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput
from pyspark.sql import SparkSession


p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--endpoint_name", "--feature_endpoint_name", "--stream_features"]:
    p.add_argument(arg, required=True)
p.add_argument("--batch_features", default="")
a = p.parse_args()
# Keep the existing feature-inspection endpoint streaming-only (no destructive rebuild).
# The MODEL endpoint resolves both batch and streaming features through the champion's own lineage.
FEATURE_NAMES = [i.split("=")[0].strip() for i in a.stream_features.split(",") if i.strip()]
BATCH_FEATURE_NAMES = [i.split("=")[0].strip() for i in a.batch_features.split(",") if i.strip()]

# Online table prefixes: must match ONLINE_TABLE_PREFIX and the batch table_name_prefix in setup_features.py.
STREAM_ONLINE_PREFIX = "fraud_stream_online"
BATCH_ONLINE_PREFIX = "fraud_batch_online"
spark = SparkSession.builder.getOrCreate()


def find_online_table(prefix, feature_names, need_rows):
    """Full name of an online table named <prefix>_* that has every feature column (and rows, if need_rows), else None."""
    rows = spark.sql(
        f"SELECT table_name FROM `{a.catalog}`.information_schema.tables "
        "WHERE table_schema = :schema AND startswith(table_name, :prefix) ORDER BY created DESC",
        args={"schema": a.schema, "prefix": f"{prefix}_"},
    ).collect()
    for r in rows:
        full_name = f"`{a.catalog}`.`{a.schema}`.`{r.table_name}`"
        try:
            df = spark.table(full_name)
            if not set(feature_names) <= set(df.columns):
                continue                      # an older table with a different feature list
            if need_rows and df.limit(1).count() == 0:
                continue                      # created, not filled yet
            return full_name
        except Exception as e:                # still being created in Lakebase
            print(f"  {full_name} not readable yet: {str(e)[:120]}")
    return None


def wait_for_online_tables(timeout_min=45, poll_s=30):
    # Batch: filled from history in one go, so wait for rows too. Streaming: only existence, because it starts
    # from the latest table version and has rows only once live traffic arrives.
    wanted = [(STREAM_ONLINE_PREFIX, FEATURE_NAMES, False)]
    if BATCH_FEATURE_NAMES:
        wanted.append((BATCH_ONLINE_PREFIX, BATCH_FEATURE_NAMES, True))
    start = time.time()
    while True:
        missing = []
        for prefix, names, need_rows in wanted:
            found = find_online_table(prefix, names, need_rows)
            if found:
                print(f"Online table ready: {found}")
            else:
                missing.append(prefix)
        if not missing:
            return
        waited = int(time.time() - start)
        if waited > timeout_min * 60:
            raise TimeoutError(
                f"No ready online table for {missing} in {a.catalog}.{a.schema} after {timeout_min} min. "
                "Check the databricks_feature_materialization_* pipelines and the online store state.")
        print(f"  waiting for online tables {missing} ({waited}s so far), checking again in {poll_s}s")
        time.sleep(poll_s)


w = WorkspaceClient()
fe = FeatureEngineeringClient()
mlflow.set_registry_uri("databricks-uc")
model_name = f"{a.catalog}.{a.schema}.fraud_detection_model"
champion = MlflowClient().get_model_version_by_alias(model_name, "champion")
version = champion.version
if a.batch_features:
    run = MlflowClient().get_run(champion.run_id)
    assert run.data.tags.get("feature_set") == "online_plus_offline", "Champion must be the combined model"

# ---- Both endpoints look features up in the online store: make sure its tables exist first ----
wait_for_online_tables()

# ---- Feature serving endpoint: start it first, it deploys while the model endpoint does ----
# A new feature list gets a distinct spec. Preserve existing inspection endpoints;
# switching immutable specs requires a separately named endpoint, never deletion.
spec_hash = hashlib.md5(",".join(FEATURE_NAMES).encode()).hexdigest()[:6]
spec_name = f"{a.catalog}.{a.schema}.fraud_live_features_{spec_hash}"
features = [fe.get_feature(full_name=f"{a.catalog}.{a.schema}.{n}") for n in FEATURE_NAMES]
try:
    fe.create_feature_spec(name=spec_name, features=features)
except Exception as e:
    print(f"Feature spec {spec_name}: {str(e)[:120]}")
existing = [e.name for e in w.serving_endpoints.list()]
if a.feature_endpoint_name in existing:
    current = w.serving_endpoints.get(a.feature_endpoint_name).config.served_entities
    if current and current[0].entity_name == spec_name:
        print(f"Feature serving endpoint '{a.feature_endpoint_name}' already uses {spec_name}")
    else:
        print(f"Preserving existing inspection endpoint '{a.feature_endpoint_name}' on its current feature spec. "
              f"To inspect another feature list, supply a new --feature_endpoint_name; candidate spec: {spec_name}.")
if a.feature_endpoint_name not in existing:
    fe.create_feature_serving_endpoint(
        name=a.feature_endpoint_name,
        config=EndpointCoreConfig(served_entities=ServedEntity(
            feature_spec_name=spec_name, workload_size="Small", scale_to_zero_enabled=True)),
    )
    print(f"Creating feature serving endpoint '{a.feature_endpoint_name}'")

# ---- Model serving endpoint (waits until ready) ----
served = [ServedEntityInput(entity_name=model_name, entity_version=str(version),
                            workload_size="Small", scale_to_zero_enabled=True)]
if a.endpoint_name in existing:
    w.serving_endpoints.update_config_and_wait(name=a.endpoint_name, served_entities=served,
                                               timeout=timedelta(minutes=40))
else:
    w.serving_endpoints.create_and_wait(name=a.endpoint_name, config=EndpointCoreConfigInput(name=a.endpoint_name, served_entities=served),
                                        timeout=timedelta(minutes=40))
print(f"Model endpoint '{a.endpoint_name}' is serving {model_name} v{version}")

# ---- Wait for the feature serving endpoint too ----
start = time.time()
while True:
    state = w.serving_endpoints.get(a.feature_endpoint_name).state
    ready, updating = str(state.ready), str(state.config_update)
    if "NOT_READY" not in ready and "IN_PROGRESS" not in updating:
        print(f"Feature serving endpoint '{a.feature_endpoint_name}' is ready")
        break
    if "FAILED" in updating:
        raise RuntimeError(f"Feature endpoint update failed: {state}")
    if time.time() - start > 30 * 60:
        raise TimeoutError(f"Feature endpoint not ready after 30 min: {state}")
    time.sleep(20)
