"""RTML live monitor: a Databricks App that shows what is happening inside the Lakebase online feature store and lets
you simulate the fraud model.

Data flow it visualizes:   JSON file -> SDP (silver) -> streaming materialization -> Lakebase online store -> endpoints

- A background sampler reads the online store tables in Lakebase (Postgres) every ~1 s and records every row
  upsert it sees (each row carries `commit_time`, `event_time` and `is_timer`). The charts come from that buffer.
- /api/score calls the Feature Serving endpoint (live features) and the Model Serving endpoint (fraud probability).
- /api/burst drops a card-testing burst into the landing Volume, so you can watch it travel through the whole path.
- /api/customize/* checks the upstream-source config a customer enters (Customize tab) and saves it for the Genie
  skills in skills/rtml-source-* (see customize.py).

Everything runs as the app's service principal, except the Customize tab's Unity Catalog lookups, which run as the
signed-in user when the app has user authorization.
"""
import asyncio
import io
import json
import logging
import os
import random
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import uvicorn
from databricks.sdk import WorkspaceClient
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

import customize

log = logging.getLogger("rtml-monitor")
logging.basicConfig(level=logging.INFO)

# ---------------------------------------------------------------- configuration (all injected by app.yaml)
w = WorkspaceClient()

# The Lakebase project behind the online feature store has the same name as the store.
PG_PROJECT = os.environ["LAKEBASE_PROJECT"]
PG_BRANCH = os.environ.get("LAKEBASE_BRANCH", "production")
PG_ENDPOINT_ID = os.environ.get("LAKEBASE_ENDPOINT_ID", "primary")
LAKEBASE_ENDPOINT = f"projects/{PG_PROJECT}/branches/{PG_BRANCH}/endpoints/{PG_ENDPOINT_ID}"
PG_DATABASE = os.environ["LAKEBASE_DATABASE"]            # the online store creates one database per catalog, named after it
PG_SCHEMA = os.environ["LAKEBASE_SCHEMA"]                # same name as the Unity Catalog schema
PG_USER = os.environ.get("PGUSER") or os.environ["DATABRICKS_CLIENT_ID"]   # the app's service principal
PG_HOST = os.environ.get("LAKEBASE_HOST") or w.postgres.get_endpoint(name=LAKEBASE_ENDPOINT).status.hosts.host
TABLE_PREFIX = os.environ.get("ONLINE_TABLE_PREFIX", "fraud_stream_online")
MODEL_ENDPOINT = os.environ["MODEL_ENDPOINT"]
FEATURE_ENDPOINT = os.environ["FEATURE_ENDPOINT"]
LANDING_PATH = os.environ["LANDING_PATH"]
SAMPLE_SECONDS = float(os.environ.get("SAMPLE_SECONDS", "1.0"))
BUCKET_SECONDS = 10   # micro-batch commits arrive in bursts, so 10 s buckets read smoother than 5 s
HISTORY_MINUTES = 30

# ---------------------------------------------------------------- Lakebase connection (OAuth token, refreshed)
_tok = {"value": None, "at": 0.0}
_tok_lock = threading.Lock()


def lakebase_token():
    with _tok_lock:
        if _tok["value"] is None or time.time() - _tok["at"] > 40 * 60:
            _tok["value"] = w.postgres.generate_database_credential(endpoint=LAKEBASE_ENDPOINT).token
            _tok["at"] = time.time()
        return _tok["value"]


class TokenConnection(psycopg.Connection):
    @classmethod
    def connect(cls, conninfo="", **kwargs):
        kwargs["password"] = lakebase_token()
        return super().connect(conninfo, **kwargs)


pool = ConnectionPool(
    conninfo=f"host={PG_HOST} dbname={PG_DATABASE} user={PG_USER} sslmode=require",
    connection_class=TokenConnection, min_size=1, max_size=4, max_lifetime=30 * 60, open=False,
    kwargs={"autocommit": True},
)

# ---------------------------------------------------------------- shared state
STATE = {
    "tables": {},            # table_name -> set(columns), the online store tables found in the schema
    "customers": None,       # customers (rows) in the online store
    "customers_at": 0.0,
    "last_commit": None,     # newest commit_time seen (naive UTC datetime)
    "db_now": None,          # Lakebase clock at the last sample (naive UTC)
    "sampled_at": 0.0,
    "error": None,
}
# One entry per row upsert seen in Lakebase: (commit_epoch, is_timer, lag_seconds, customer_id, table)
EVENTS = deque(maxlen=200_000)
_watermark = {}              # table -> newest commit_time already recorded
_seen = {}                   # table -> {(customer_id, commit_time)} near the watermark, to avoid double counting
_lock = threading.Lock()


def _epoch(dt):
    return dt.replace(tzinfo=timezone.utc).timestamp()


def discover_tables(cur):
    cur.execute(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name LIKE %s", (PG_SCHEMA, TABLE_PREFIX + "%"))
    tables = {}
    for t, c in cur.fetchall():
        tables.setdefault(t, set()).add(c)
    return {t: cols for t, cols in tables.items() if {"customer_id", "commit_time", "event_time", "is_timer"} <= cols}


def sample_once():
    """Read new row upserts from every online store table and append them to EVENTS."""
    with pool.connection() as conn, conn.cursor() as cur:
        if not STATE["tables"] or time.time() - STATE["sampled_at"] > 60:
            STATE["tables"] = discover_tables(cur)
        cur.execute("SELECT now() AT TIME ZONE 'utc'")
        STATE["db_now"] = cur.fetchone()[0]
        newest = None
        for table in STATE["tables"]:
            first = table not in _watermark
            since = (STATE["db_now"] - timedelta(minutes=10)) if first else _watermark[table] - timedelta(seconds=5)
            cur.execute(
                f'SELECT customer_id, commit_time, event_time, is_timer FROM "{PG_SCHEMA}"."{table}" '
                "WHERE commit_time > %s ORDER BY commit_time", (since,))
            seen = _seen.setdefault(table, set())
            rows = cur.fetchall()
            with _lock:
                for cust, commit_time, event_time, is_timer in rows:
                    key = (cust, commit_time)
                    if key in seen:
                        continue
                    seen.add(key)
                    lag = max(0.0, (commit_time - event_time).total_seconds()) if (event_time and not is_timer) else None
                    EVENTS.append((_epoch(commit_time), bool(is_timer), lag, cust, table))
                    if table not in _watermark or commit_time > _watermark[table]:
                        _watermark[table] = commit_time
                    if newest is None or commit_time > newest:
                        newest = commit_time
                horizon = _watermark.get(table, since) - timedelta(seconds=30)
                _seen[table] = {k for k in seen if k[1] >= horizon}
        if newest and (STATE["last_commit"] is None or newest > STATE["last_commit"]):
            STATE["last_commit"] = newest
        if STATE["tables"] and (STATE["customers"] is None or time.time() - STATE["customers_at"] > 10):
            cur.execute(f'SELECT count(*) FROM "{PG_SCHEMA}"."{sorted(STATE["tables"])[0]}"')
            STATE["customers"], STATE["customers_at"] = cur.fetchone()[0], time.time()
    STATE["sampled_at"] = time.time()
    STATE["error"] = None


def sampler_loop():
    pool.open(wait=False)
    while True:
        try:
            sample_once()
        except Exception as e:  # keep sampling through scale-to-zero wake-ups, token expiry, etc.
            STATE["error"] = f"{type(e).__name__}: {e}"
            log.warning("sampler error: %s", STATE["error"])
        time.sleep(SAMPLE_SECONDS)


# ---------------------------------------------------------------- API
@asynccontextmanager
async def lifespan(_app):
    threading.Thread(target=sampler_loop, daemon=True).start()
    yield


app = FastAPI(title="RTML live monitor", lifespan=lifespan)


def _pct(values, q):
    if not values:
        return None
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


@app.get("/api/live")
def live(minutes: int = 10):
    minutes = max(1, min(HISTORY_MINUTES, minutes))
    now = (STATE["db_now"] and _epoch(STATE["db_now"])) or time.time()
    end = int(now // BUCKET_SECONDS) * BUCKET_SECONDS
    start = end - minutes * 60 + BUCKET_SECONDS
    buckets = {b: {"t": b * 1000, "events": 0, "windows": 0, "lags": []} for b in range(start, end + 1, BUCKET_SECONDS)}
    recent60, lags300, latest = 0, [], []
    with _lock:
        snapshot = list(EVENTS)
    for ts, is_timer, lag, cust, table in snapshot:
        b = int(ts // BUCKET_SECONDS) * BUCKET_SECONDS
        if b in buckets:
            bk = buckets[b]
            bk["windows" if is_timer else "events"] += 1
            if lag is not None:
                bk["lags"].append(lag)
        if ts >= now - 60:
            recent60 += 1
        if lag is not None and ts >= now - 300:
            lags300.append(lag)
    for ts, is_timer, lag, cust, table in snapshot[-12:][::-1]:
        latest.append({"t": ts * 1000, "customer_id": cust, "kind": "window expiry" if is_timer else "new event",
                       "lag_s": None if lag is None else round(lag, 1), "table": table.rsplit("_", 1)[-1]})
    series = [{"t": b["t"], "events": b["events"], "windows": b["windows"],
               "lag_avg": round(sum(b["lags"]) / len(b["lags"]), 2) if b["lags"] else None,
               "lag_max": round(max(b["lags"]), 2) if b["lags"] else None} for b in buckets.values()]
    last = STATE["last_commit"]
    return {
        "series": series, "bucket_seconds": BUCKET_SECONDS, "latest": latest,
        "kpi": {
            "customers": STATE["customers"],
            "upserts_60s": recent60,
            "lag_p50_s": None if not lags300 else round(_pct(lags300, 0.5), 1),
            "lag_p95_s": None if not lags300 else round(_pct(lags300, 0.95), 1),
            "last_commit_age_s": None if not last else round(max(0.0, now - _epoch(last)), 1),
            "tables": sorted(t.rsplit("_", 1)[-1] for t in STATE["tables"]),
        },
        "error": STATE["error"],
        "server_time": now * 1000,
    }


@app.get("/api/hot")
def hot(limit: int = 12):
    """Customers with the most activity in the last 10 minutes, to pick a customer to simulate."""
    table = next((t for t, cols in STATE["tables"].items() if "txn_count_10m" in cols), None)
    if not table:
        return {"customers": []}
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(f'SELECT customer_id, txn_count_10m FROM "{PG_SCHEMA}"."{table}" '
                    "WHERE txn_count_10m IS NOT NULL AND txn_count_10m > 0 ORDER BY txn_count_10m DESC, commit_time DESC LIMIT %s",
                    (max(1, min(limit, 50)),))
        return {"customers": [{"customer_id": c, "txn_count_10m": int(n)} for c, n in cur.fetchall()]}


def invoke(endpoint, records):
    t0 = time.time()
    for attempt in range(3):   # endpoints can blip while a new model version rolls out
        try:
            out = w.api_client.do("POST", f"/serving-endpoints/{endpoint}/invocations", body={"dataframe_records": records})
            break
        except Exception:
            if attempt == 2:
                raise
            time.sleep(1.5)
    return out, round((time.time() - t0) * 1000)


def live_features(customer_id):
    out, ms = invoke(FEATURE_ENDPOINT, [{"customer_id": customer_id}])
    return (out.get("outputs") or [{}])[0], ms


class ScoreIn(BaseModel):
    customer_id: str = Field(min_length=1, max_length=64)
    amount: float = Field(ge=0, le=1_000_000)
    is_online: bool = True


@app.post("/api/score")
def score(body: ScoreIn):
    try:
        feats, f_ms = live_features(body.customer_id)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")  # the model signature is a naive UTC timestamp
        out, m_ms = invoke(MODEL_ENDPOINT, [{
            "customer_id": body.customer_id, "transaction_timestamp": now,
            "transaction_amount": body.amount, "is_online": int(body.is_online)}])
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"{type(e).__name__}: {e}")
    pred = (out.get("predictions") or [None])[0]
    if isinstance(pred, (list, tuple)) and len(pred) == 2:    # predict_proba: [P(legit), P(fraud)]
        prob, kind = float(pred[1]), "probability"
    else:                                                      # older model versions return the 0/1 class
        prob, kind = float(pred), "class"
    return {"customer_id": body.customer_id, "fraud_probability": prob, "output_kind": kind, "features": feats,
            "feature_ms": f_ms, "model_ms": m_ms, "scored_at": time.time() * 1000}


class BurstIn(BaseModel):
    customer_id: str = Field(min_length=1, max_length=64)
    n: int = Field(default=12, ge=1, le=60)


@app.post("/api/burst")
def burst(body: BurstIn):
    """Card-testing burst for one customer: n online transactions, labeled fraud (same rule as the notebook)."""
    now = datetime.now(timezone.utc)
    rows = []
    for _ in range(body.n):
        ts = now - timedelta(seconds=random.uniform(0, 4))
        rows.append({
            "transaction_id": str(uuid.uuid4()), "customer_id": body.customer_id,
            "merchant_id": f"MERCH_{random.randrange(500)}", "transaction_amount": round(random.uniform(400, 2000), 2),
            "transaction_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "merchant_category": random.choice(["electronics", "online_retail"]), "is_online": True,
            "country_code": random.choice(["US", "UK", "DE", "FR", "JP", "BR", "IN"]), "is_fraud": 1})
    name = f"txns_app_burst_{now.strftime('%Y%m%dT%H%M%S%f')}_{uuid.uuid4().hex[:6]}.json"
    payload = ("\n".join(json.dumps(r) for r in rows) + "\n").encode()
    try:   # written straight to its final name: Auto Loader ignores only `_`-prefixed names, and the file is tiny
        w.files.upload(f"{LANDING_PATH}/{name}", io.BytesIO(payload), overwrite=True)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"{type(e).__name__}: {e}")
    return {"customer_id": body.customer_id, "rows": body.n, "file": name, "sent_at": time.time() * 1000}


CONTEXT_FILE = Path(__file__).parent / "context.json"   # written by deploy_app.py: links, model metrics, features


@app.get("/api/context")
def context():
    """Names, links (MLflow experiment and run, model, pipeline, jobs, tables, endpoints), metrics and the feature list."""
    try:
        return json.loads(CONTEXT_FILE.read_text())
    except FileNotFoundError:
        return {"missing": True, "features": [], "resources": [], "links": {}, "model": {}}


# ---------------------------------------------------------------- Customize tab: validate + save the source config
# `_`-prefixed folder: Auto Loader skips it, so the pipeline never reads the config as transactions.
CUSTOMIZE_FILE = f"{LANDING_PATH}/_customize/source_config.json"


class CustomizeIn(BaseModel):
    path: str = Field(pattern=r"^(synthetic|A|B1|B2|C1|C2)$")
    values: dict[str, str] = Field(default_factory=dict, max_length=60)


def _customize_checks(body: CustomizeIn, request: Request):
    values = {k[:64]: str(v)[:1000] for k, v in body.values.items()}
    uw, who = customize.user_client(w, request.headers.get("x-forwarded-access-token"))
    return values, who, customize.validate(body.path, values, uw, w, who)


@app.get("/api/customize")
def customize_get():
    """The saved config, if any, so the form can be pre-filled."""
    try:
        saved = json.loads(w.files.download(CUSTOMIZE_FILE).contents.read())
    except Exception:
        saved = None
    return {"config_path": CUSTOMIZE_FILE, "saved": saved}


@app.post("/api/customize/validate")
def customize_validate(body: CustomizeIn, request: Request):
    _, who, checks = _customize_checks(body, request)
    return {"checks": list(checks), "ready": checks.ready, "checked_as": who,
            "genie_prompt": customize.genie_prompt(body.path, CUSTOMIZE_FILE)}


@app.post("/api/customize/save")
def customize_save(body: CustomizeIn, request: Request):
    """Re-validate, then save. Nothing is saved while a check fails."""
    values, who, checks = _customize_checks(body, request)
    if not checks.ready:
        return {"saved": False, "checks": list(checks), "ready": False, "checked_as": who}
    doc = customize.saved_document(body.path, values, checks, request.headers.get("x-forwarded-email"),
                                   w.config.host, CUSTOMIZE_FILE)
    doc["checked_as"] = who
    try:
        w.files.upload(CUSTOMIZE_FILE, io.BytesIO(json.dumps(doc, indent=2).encode()), overwrite=True)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"{type(e).__name__}: {e}")
    return {"saved": True, **doc}


@app.get("/api/health")
def health():
    return {"ok": STATE["error"] is None, "tables": list(STATE["tables"]), "error": STATE["error"]}


STATIC = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", 8000)))
