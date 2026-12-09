"""Task 1: online feature store + streaming Feature Views + streaming materialization (Labs 1 and 2 of the notebook).

- Creates the Lakebase online store if it doesn't exist and waits until it is AVAILABLE.
- Registers the streaming Feature Views (several aggregations and windows, from --stream_features) on <catalog>.<schema>.transactions_silver (a Delta source fed by the continuous SDP).
- Starts ONE streaming pipeline (StreamingMode) that reads the table's change feed and writes the online store.

Re-runnable: existing store, Feature Views and materializations are reused.
"""
import argparse
import time
from datetime import timedelta

from pyspark.sql import SparkSession
from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import (
    AggregationFunction, Avg, ColumnSelection, Count, DeltaTableSource, FieldDefinition, Max, Min,
    OnlineStoreConfig, OfflineStoreConfig, RequestSource, RollingWindow, SlidingWindow,
    ScalarDataType, StreamingMode, StddevPop, Sum, TableTrigger,
)

UNITS = {"m": "minutes", "h": "hours", "d": "days"}


def parse_stream_features(spec):
    """'name=op:column:window,...' -> {name: (op, column, timedelta)}. Same format in every task of the job."""
    out = {}
    for item in filter(None, (i.strip() for i in spec.split(","))):
        name, rest = item.split("=")
        op, column, window = rest.split(":")
        out[name.strip()] = (op, column, timedelta(**{UNITS[window[-1]]: int(window[:-1])}))
    return out


REQUEST_FEATURES = ["transaction_amount", "is_online"]   # a RequestSource feature must be named like its column
OPERATORS = {"count": Count, "sum": Sum, "avg": Avg, "min": Min, "max": Max, "std": StddevPop}
ONLINE_TABLE_PREFIX = "fraud_stream_online"

p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--online_store", "--stream_features"]:
    p.add_argument(arg, required=True)
p.add_argument("--batch_features", default="")
a = p.parse_args()
STREAM_FEATURES = parse_stream_features(a.stream_features)

spark = SparkSession.builder.getOrCreate()
fe = FeatureEngineeringClient()
silver = f"{a.catalog}.{a.schema}.transactions_silver"

# The streaming pipeline reads the change feed, so the source needs it on.
props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {silver}").collect()}
assert props.get("delta.enableChangeDataFeed") == "true", f"{silver} needs delta.enableChangeDataFeed=true"
print(f"Source {silver}: {spark.table(silver).count():,} rows, change data feed on")

# ---- Online feature store (Lab 1) ----
try:
    store = fe.get_online_store(name=a.online_store)
    print(f"Reusing online store '{a.online_store}' (state: {store.state})")
except Exception:
    fe.create_online_store(name=a.online_store, capacity="CU_1")
    print(f"Creating online store '{a.online_store}'")

# ---- Streaming Feature Views on the Delta source (Lab 2b) ----
source = DeltaTableSource(catalog_name=a.catalog, schema_name=a.schema, table_name="transactions_silver")
features, created = [], []
for name, (agg, field, window) in STREAM_FEATURES.items():
    full_name = f"{a.catalog}.{a.schema}.{name}"
    try:
        features.append(fe.get_feature(full_name=full_name))
    except Exception:
        features.append(fe.create_feature(
            catalog_name=a.catalog, schema_name=a.schema, name=name,
            source=source, entity=["customer_id"], timeseries_column="transaction_timestamp",
            function=AggregationFunction(OPERATORS[agg](input=field), RollingWindow(window_duration=window)),
        ))
        created.append(name)
    print(f"  Feature View {full_name}: {agg}({field}), rolling {window}{'' if name in created else ' (already registered)'}")

# ---- Request-time features ----
# Model Serving only hands the model the declared features. transaction_amount and is_online arrive in the
# request, so they are declared as RequestSource features (pass-through, nothing to materialize).
request_source = RequestSource(schema=[
    FieldDefinition(name="transaction_amount", data_type=ScalarDataType.DOUBLE),
    FieldDefinition(name="is_online", data_type=ScalarDataType.INTEGER),
])
for name in REQUEST_FEATURES:
    full_name = f"{a.catalog}.{a.schema}.{name}"
    try:
        fe.get_feature(full_name=full_name)
    except Exception:
        fe.create_feature(catalog_name=a.catalog, schema_name=a.schema, name=name,
                          source=request_source, function=ColumnSelection(name))
    print(f"  Request feature {full_name}: passes '{name}' from the request to the model")

# ---- Wait for the store, then start streaming materialization (Lab 2c) ----
start = time.time()
while True:
    state = str(fe.get_online_store(name=a.online_store).state)
    if "AVAILABLE" in state:
        print(f"Online store '{a.online_store}' is AVAILABLE")
        break
    if time.time() - start > 30 * 60:
        raise TimeoutError(f"Online store still {state} after 30 min")
    print(f"  store {state}, checking again in 20s")
    time.sleep(20)

# Reuse actual materializations, not just registration: a failed first materialization is retryable.
to_start = [f for f, n in zip(features, STREAM_FEATURES)
            if not fe.list_materialized_features(feature_name=f"{a.catalog}.{a.schema}.{n}")]
if to_start:
    fe.materialize_features(
        features=to_start,
        online_config=OnlineStoreConfig(
            catalog_name=a.catalog, schema_name=a.schema, table_name_prefix=ONLINE_TABLE_PREFIX,
            online_store_name=a.online_store,
        ),
        trigger=StreamingMode(),
    )
    print(f"Streaming materialization started for: {', '.join(created)}")
else:
    print("All streaming Feature Views already have materializations")

# ---- Batch features: daily slides over 7/30 days, persisted offline and copied online for serving. ----
# 'Offline-only' describes the baseline's feature set, NOT where inference reads it.
batch_features = []
for item in filter(None, (i.strip() for i in a.batch_features.split(","))):
    name, spec = item.split("=")
    op, column, window, slide = (s.strip() for s in spec.split(":"))
    name = name.strip()
    full_name = f"{a.catalog}.{a.schema}.{name}"
    try:
        feature = fe.get_feature(full_name=full_name)
    except Exception:
        feature = fe.create_feature(
            catalog_name=a.catalog, schema_name=a.schema, name=name, source=source,
            entity=["customer_id"], timeseries_column="transaction_timestamp",
            function=AggregationFunction(OPERATORS[op](input=column), SlidingWindow(
                window_duration=timedelta(**{UNITS[window[-1]]: int(window[:-1])}),
                slide_duration=timedelta(**{UNITS[slide[-1]]: int(slide[:-1])}))),
        )
    if not fe.list_materialized_features(feature_name=full_name):
        batch_features.append(feature)
    print(f"  Batch Feature View {full_name}: {window} lookback, {slide} slide")
if batch_features:
    fe.materialize_features(
        features=batch_features,
        offline_config=OfflineStoreConfig(catalog_name=a.catalog, schema_name=a.schema,
                                         table_name_prefix="fraud_batch_offline"),
        online_config=OnlineStoreConfig(catalog_name=a.catalog, schema_name=a.schema,
                                       table_name_prefix="fraud_batch_online", online_store_name=a.online_store),
        trigger=TableTrigger(),
    )
    print(f"Started offline + online batch materialization for {len(batch_features)} features")
