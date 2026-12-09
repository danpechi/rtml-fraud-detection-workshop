"""Task 2: train the fraud model on the Feature Views and register it (Lab 3 of the notebook).

create_training_set joins each labeled transaction in transactions_silver (about 1M rows of history plus the live rows)
to the streaming features AS THEY WERE at that moment (point-in-time correct). fe.log_model keeps the feature lineage,
so the serving endpoint looks the live values up in the online store by itself.
"""
import argparse
from datetime import timedelta

import mlflow
import pyspark.sql.functions as F
from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession
from sklearn.compose import ColumnTransformer
import hashlib
import math
from sklearn.metrics import average_precision_score, classification_report, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from xgboost import XGBClassifier
from databricks.feature_engineering import FeatureEngineeringClient

REQUEST_FEATURE_NAMES = ["transaction_amount", "is_online"]                   # sent by the caller in the request


p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--stream_features"]:
    p.add_argument(arg, required=True)
p.add_argument("--batch_features", required=True)
a = p.parse_args()
# Same --stream_features string as setup_features (name=op:column:window,...). Looked up in the online store.
STREAM_FEATURE_NAMES = [i.split("=")[0].strip() for i in a.stream_features.split(",") if i.strip()]
BATCH_FEATURE_NAMES = [i.split("=")[0].strip() for i in a.batch_features.split(",") if i.strip()]
assert BATCH_FEATURE_NAMES, "Supply batch features for the offline baseline"
BASE_FEATURE_NAMES = REQUEST_FEATURE_NAMES + BATCH_FEATURE_NAMES
FEATURE_NAMES = BASE_FEATURE_NAMES + STREAM_FEATURE_NAMES

spark = SparkSession.builder.getOrCreate()
fe = FeatureEngineeringClient()
mlflow.set_registry_uri("databricks-uc")
me = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{me}/rtml_fraud_train_and_serve")

model_name = f"{a.catalog}.{a.schema}.fraud_detection_model"
silver = f"{a.catalog}.{a.schema}.transactions_silver"
features = [fe.get_feature(full_name=f"{a.catalog}.{a.schema}.{n}") for n in FEATURE_NAMES]

labeled_df = spark.table(silver)
# transactions_history is the authoritative label table for the backfilled rows. Labels are corrected there
# without touching silver, so the change feed that feeds the online store stays append-only.
history = f"{a.catalog}.{a.schema}.transactions_history"
if spark.catalog.tableExists(history):
    hist_labels = spark.table(history).select("transaction_id", F.col("is_fraud").alias("hist_fraud"))
    labeled_df = (labeled_df.join(hist_labels, "transaction_id", "left")
                  .withColumn("is_fraud", F.coalesce("hist_fraud", F.col("is_fraud"))))
labeled_df = labeled_df.select(
    "transaction_id", "customer_id", "transaction_timestamp", "transaction_amount",
    F.col("is_online").cast("int").alias("is_online"), F.col("is_fraud").cast("int").alias("is_fraud"),
)
print(f"Labeled rows: {labeled_df.count():,}")
training_set = fe.create_training_set(df=labeled_df, features=features, label="is_fraud",
                                      exclude_columns=["customer_id", "transaction_timestamp"])
pdf = training_set.load_df().toPandas()
print(f"Training set: {pdf.shape[0]:,} rows, columns {list(pdf.columns)}")

pdf = pdf.sort_values("transaction_id").reset_index(drop=True)
assert pdf.transaction_id.is_unique, "Duplicate transaction IDs would bias the comparison"
X, y = pdf[FEATURE_NAMES].astype("float64"), pdf["is_fraud"]
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

# Preserve the workshop's documented random holdout. Both variants see EXACTLY the same rows.
# This is a synthetic demonstration, not a temporal or customer-disjoint production validation.
client = MlflowClient()
params = dict(n_estimators=200, max_depth=5, learning_rate=0.1, eval_metric="logloss", random_state=42,
              scale_pos_weight=float((y_train == 0).sum() / max((y_train == 1).sum(), 1)))
split_hash = hashlib.sha256("\n".join(pdf.loc[X_test.index, "transaction_id"].tolist()).encode()).hexdigest()
results = {}
with mlflow.start_run(run_name="offline_vs_online_comparison") as comparison:
    comparison_id = comparison.info.run_id
    mlflow.log_params({"split": "stratified_random_80_20", "seed": 42, "test_id_sha256": split_hash})
    for variant, columns in [("offline_only", BASE_FEATURE_NAMES), ("online_plus_offline", FEATURE_NAMES)]:
        with mlflow.start_run(run_name=variant, nested=True) as run:
            mlflow.set_tags({"comparison_id": comparison_id, "feature_set": variant})
            mlflow.log_params({**params, "feature_count": len(columns), "test_id_sha256": split_hash})
            mlflow.log_dict({"features": columns, "batch": BATCH_FEATURE_NAMES,
                             "streaming": STREAM_FEATURE_NAMES if variant != "offline_only" else [],
                             "request": REQUEST_FEATURE_NAMES}, "features.json")
            model = Pipeline([
                ("select", ColumnTransformer([("features", "passthrough", columns)], remainder="drop")),
                ("xgb", XGBClassifier(**params)),
            ])
            model.fit(X_train, y_train)
            probabilities = model.predict_proba(X_test)[:, 1]
            # Fixed alert budget: exactly ceil(0.5% * test rows), stable ordering for score ties.
            import numpy as np
            top = np.argsort(-probabilities, kind="stable")[:max(1, math.ceil(0.005 * len(y_test)))]
            metrics = {"auc_roc": float(roc_auc_score(y_test, probabilities)),
                       "pr_auc": float(average_precision_score(y_test, probabilities)),
                       "recall_at_0_5pct_alerts": float(y_test.iloc[top].sum() / max(y_test.sum(), 1)),
                       "precision_at_0_5pct_alerts": float(y_test.iloc[top].mean()),
                       "fraud_rate": float(y_test.mean()), "training_rows": len(X_train),
                       "test_rows": len(X_test), "n_final_fit": len(X)}
            mlflow.log_metrics(metrics)
            mlflow.log_dict(classification_report(y_test, model.predict(X_test), output_dict=True,
                                                  zero_division=0), "holdout_report.json")
            # Refit fixed recipe on all available data; displayed metrics stay from the holdout fit above.
            model.fit(X, y)
            for name, value in zip(columns, model.named_steps["xgb"].feature_importances_):
                mlflow.log_metric(f"importance_{name}", float(value))
            variant_set = fe.create_training_set(
                df=labeled_df.drop("transaction_id"),
                features=[f for f in features if f.name.split(".")[-1] in columns], label="is_fraud",
                exclude_columns=["customer_id", "transaction_timestamp"],
            )
            fe.log_model(model=model, artifact_path="fraud_model", flavor=mlflow.sklearn,
                         training_set=variant_set, registered_model_name=model_name,
                         # Counts come back from the online store as int64; MLflow won't cast int64 -> float64,
                         # so the signature must declare them as long, not double.
                         input_example=X[columns].head(3).fillna(
                             {c: 0 for c in columns if c.startswith("txn_count_")}).astype(
                             {c: "int64" for c in columns if c.startswith("txn_count_")}),
                         pyfunc_predict_fn="predict_proba")
            # Resolve only THIS run's version; never promote another concurrent run's latest version.
            versions = [v for v in client.search_model_versions(f"name='{model_name}'")
                        if v.run_id == run.info.run_id]
            assert len(versions) == 1, f"Expected one model version for run {run.info.run_id}"
            version = versions[0].version
            client.set_model_version_tag(model_name, version, "comparison_id", comparison_id)
            results[variant] = {"version": str(version), "run_id": run.info.run_id, "metrics": metrics}
            print(variant, results[variant])
    delta = results["online_plus_offline"]["metrics"]["pr_auc"] - results["offline_only"]["metrics"]["pr_auc"]
    mlflow.log_metric("pr_auc_delta", delta)
    mlflow.log_dict(results, "comparison.json")
    combined = results["online_plus_offline"]
    client.set_model_version_tag(model_name, combined["version"], "baseline_version", results["offline_only"]["version"])
    client.set_tag(combined["run_id"], "baseline_version", results["offline_only"]["version"])
    client.set_registered_model_alias(model_name, "baseline", results["offline_only"]["version"])
    client.set_registered_model_alias(model_name, "champion", combined["version"])
    print(f"PR-AUC difference: {delta:+.4f}. Champion is the online + offline model v{combined['version']}.")
    if delta <= 0:
        print("No improvement on this holdout. The app reports the measured result without manufacturing uplift.")
