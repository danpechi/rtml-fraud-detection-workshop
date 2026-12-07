"""End-to-end sync check: drops one file of 12 transactions for a brand-new customer into the landing Volume and
polls the Feature Serving endpoint until the customer's streaming features move. The elapsed time is the whole path:
file -> Auto Loader -> SDP silver -> change feed -> streaming materialization -> Lakebase online store -> endpoint.

    DATABRICKS_CONFIG_PROFILE=<profile> python3 sync_check.py <catalog> <schema> <feature_endpoint>
"""
import json, subprocess, sys, time, uuid, os, tempfile
from datetime import datetime, timezone

if len(sys.argv) != 4:
    sys.exit(__doc__)
CATALOG, SCHEMA, EP = sys.argv[1:4]
VOL = f"/Volumes/{CATALOG}/{SCHEMA}/{os.environ.get('LANDING_VOLUME', 'landing')}"
CUST = f"CUST_LAG{uuid.uuid4().hex[:6]}"


def feats():
    r = subprocess.run(["databricks", "api", "post", f"/serving-endpoints/{EP}/invocations", "--json",
                        json.dumps({"dataframe_records": [{"customer_id": CUST}]})], capture_output=True, text=True)
    try:
        return json.loads(r.stdout)["outputs"][0]
    except Exception:
        return {"error": (r.stdout + r.stderr)[:200]}


print("customer", CUST, "before:", {k: v for k, v in feats().items() if k in ("txn_count_1m", "txn_count_10m", "amount_sum_10m")})
now = datetime.now(timezone.utc)
rows = [{"transaction_id": str(uuid.uuid4()), "customer_id": CUST, "merchant_id": "MERCH_1",
         "transaction_amount": 100.0 + i, "transaction_timestamp": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
         "merchant_category": "electronics", "is_online": True, "country_code": "US", "is_fraud": 1} for i in range(12)]
tmp = os.path.join(tempfile.gettempdir(), f"_inflight_lag_{CUST}.json")
open(tmp, "w").write("\n".join(json.dumps(r) for r in rows) + "\n")
final = f"txns_lag_{CUST}.json"
subprocess.run(["databricks", "fs", "cp", tmp, f"dbfs:{VOL}/{final}"], check=True, capture_output=True)
t0 = time.time()
print("file landed; polling feature endpoint")
while time.time() - t0 < 240:
    f = feats()
    if f.get("txn_count_10m"):
        print(f"SYNCED after {time.time() - t0:.0f}s:", {k: f[k] for k in ("txn_count_1m", "txn_count_10m", "amount_sum_10m", "amount_max_1h") if k in f})
        break
    time.sleep(3)
else:
    print("NOT synced after 240s", feats())
