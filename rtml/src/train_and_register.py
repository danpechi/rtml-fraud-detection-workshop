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
from sklearn.preprocessing import FunctionTransformer
from sklearn.metrics import average_precision_score, classification_report, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from xgboost import XGBClassifier
from databricks.feature_engineering import FeatureEngineeringClient

REQUEST_FEATURE_NAMES = ["transaction_amount", "is_online"]                   # sent by the caller in the request


p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--stream_features"]:
    p.add_argument(arg, required=True)
a = p.parse_args()
# Same --stream_features string as setup_features (name=op:column:window,...). Looked up in the online store.
STREAM_FEATURE_NAMES = [i.split("=")[0].strip() for i in a.stream_features.split(",") if i.strip()]
FEATURE_NAMES = REQUEST_FEATURE_NAMES + STREAM_FEATURE_NAMES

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
    "customer_id", "transaction_timestamp", "transaction_amount",
    F.col("is_online").cast("int").alias("is_online"), F.col("is_fraud").cast("int").alias("is_fraud"),
)
print(f"Labeled rows: {labeled_df.count():,}")
training_set = fe.create_training_set(df=labeled_df, features=features, label="is_fraud")
pdf = training_set.load_df().toPandas()
print(f"Training set: {pdf.shape[0]:,} rows, columns {list(pdf.columns)}")

X, y = pdf.drop(columns=["is_fraud"]), pdf["is_fraud"]
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

MODEL_COLS = FEATURE_NAMES


def select_model_columns(df):
    """Pick the declared features by name. Serving passes the model only the features (no keys, no raw request
    columns), while the training DataFrame also carries those, so selecting by name works in both places."""
    return df[MODEL_COLS].astype("float64")


# The pipeline selects its own columns, so the served model accepts the same columns it was trained on
model = Pipeline([
    ("select", FunctionTransformer(select_model_columns)),
    ("xgb", XGBClassifier(
        n_estimators=200, max_depth=5, learning_rate=0.1, eval_metric="logloss",
        scale_pos_weight=(y_train == 0).sum() / max((y_train == 1).sum(), 1),
    )),
])

with mlflow.start_run(run_name="fraud_xgboost_feature_views"):
    model.fit(X_train, y_train)
    p_test = model.predict_proba(X_test)[:, 1]
    auc = roc_auc_score(y_test, p_test)
    mlflow.log_metric("auc_roc", auc)
    # PR-AUC (average precision) is the more honest headline with ~0.5% positives: a random model scores the
    # fraud rate, not 0.5. The live monitor app shows both, next to the fraud rate for scale.
    mlflow.log_metric("pr_auc", average_precision_score(y_test, p_test))
    mlflow.log_metric("fraud_rate", float(y.mean()))
    mlflow.log_metric("training_rows", len(pdf))
    mlflow.log_metric("test_rows", len(y_test))
    # Feature importance as metrics (importance_<feature>), so the app can show it without downloading artifacts
    for name, value in zip(MODEL_COLS, model.named_steps["xgb"].feature_importances_):
        mlflow.log_metric(f"importance_{name}", float(value))
    fe.log_model(
        model=model, artifact_path="fraud_model", flavor=mlflow.sklearn,
        training_set=training_set, registered_model_name=model_name,
        pyfunc_predict_fn="predict_proba",   # the endpoint returns [P(legit), P(fraud)] instead of a 0/1 class
    )

client = MlflowClient()
version = max(int(v.version) for v in client.search_model_versions(f"name='{model_name}'"))
client.set_registered_model_alias(model_name, "champion", str(version))
print(f"Registered {model_name} v{version} as champion | AUC-ROC {auc:.3f}")
print(classification_report(y_test, model.predict(X_test), target_names=["Legitimate", "Fraud"]))

imp = dict(zip(MODEL_COLS, model.named_steps["xgb"].feature_importances_))
print("Feature importance:", {k: round(float(v), 3) for k, v in sorted(imp.items(), key=lambda x: -x[1])})
