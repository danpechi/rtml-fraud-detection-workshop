"""Task 4: score real transactions through the endpoint, show the live features it looked up (Lab 5 of the notebook),
and check that the Lakebase sync follows the SDP: a file for a brand-new customer must show up in the Feature Serving
endpoint within a few minutes, or the task fails (the usual cause is a stopped SDP pipeline).
"""
import argparse
import io
import json
import time
import uuid
from datetime import datetime, timezone

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from databricks.sdk import WorkspaceClient

p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--endpoint_name", "--feature_endpoint_name", "--stream_features"]:
    p.add_argument(arg, required=True)
a = p.parse_args()

spark = SparkSession.builder.getOrCreate()
w = WorkspaceClient()
silver = f"{a.catalog}.{a.schema}.transactions_silver"

# One customer with fraud history, one without
labels = f"{a.catalog}.{a.schema}.transactions_history"
if not spark.catalog.tableExists(labels):
    labels = silver
fraud_cust = spark.table(labels).filter("is_fraud = 1").select("customer_id").first()[0]
clean_cust = (spark.table(labels).groupBy("customer_id").agg(F.max("is_fraud").alias("f"))
              .filter("f = 0").select("customer_id").first()[0])
# The model signature is a naive datetime, so send UTC without a timezone suffix
now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
records = [
    {"customer_id": clean_cust, "transaction_timestamp": now, "transaction_amount": 42.50,  "is_online": 0},
    {"customer_id": fraud_cust, "transaction_timestamp": now, "transaction_amount": 1999.99, "is_online": 1},
]

resp = w.serving_endpoints.query(name=a.endpoint_name, dataframe_records=records)
print("--- Model endpoint (features looked up in the online store) ---")
for r, pred in zip(records, resp.predictions):
    print(f"{r['customer_id']:>10} | ${r['transaction_amount']:>8,.2f} | online={r['is_online']} -> prediction: {pred}")

print("--- Feature serving endpoint (raw live features) ---")
for cust in (clean_cust, fraud_cust):
    out = w.api_client.do("POST", f"/serving-endpoints/{a.feature_endpoint_name}/invocations",
                          body={"dataframe_records": [{"customer_id": cust}]})
    vals = (out.get("outputs") or [{}])[0]
    print(cust)
    for k in sorted(vals):
        print(f"    {k:>16}: {vals[k]}")

# ---- Continuous sync check: file -> SDP silver -> streaming materialization -> Lakebase -> endpoint ----
def live_features(customer):
    out = w.api_client.do("POST", f"/serving-endpoints/{a.feature_endpoint_name}/invocations",
                          body={"dataframe_records": [{"customer_id": customer}]})
    return (out.get("outputs") or [{}])[0]


new_cust = f"CUST_SYNC{uuid.uuid4().hex[:6]}"
ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
rows = [{"transaction_id": str(uuid.uuid4()), "customer_id": new_cust, "merchant_id": "MERCH_1",
         "transaction_amount": 100.0 + i, "transaction_timestamp": ts, "merchant_category": "electronics",
         "is_online": True, "country_code": "US", "is_fraud": 1} for i in range(12)]
landing = f"/Volumes/{a.catalog}/{a.schema}/landing/txns_synccheck_{new_cust}.json"
assert live_features(new_cust).get("txn_count_10m") in (0, None), "new customer should start with no activity"
w.files.upload(landing, io.BytesIO(("\n".join(json.dumps(r) for r in rows) + "\n").encode()), overwrite=True)
t0 = time.time()
while time.time() - t0 < 240:
    feats = live_features(new_cust)
    if feats.get("txn_count_10m"):
        print(f"--- Sync check: OK. A file for {new_cust} reached the online store in {time.time() - t0:.0f}s "
              f"(txn_count_10m={feats['txn_count_10m']}, amount_sum_10m={feats['amount_sum_10m']})")
        break
    time.sleep(3)
else:
    raise RuntimeError("Sync check FAILED: the new file did not reach the online store in 4 minutes. "
                       "Is the SDP pipeline running (continuous), and the streaming materialization ACTIVE?")
