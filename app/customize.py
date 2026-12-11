"""Customize tab: check the upstream-source config values a customer enters, and save them for the Genie skills.

The paths and the contract are described in docs/CUSTOMIZE_DATA_SOURCE.md. The saved file is what the skills in
skills/rtml-source-* read first, so a validated value never has to be asked for again.

Who runs the checks:
- Unity Catalog tables and connections: the signed-in user, when the app has user authorization
  (scopes catalog.tables:read, catalog.connections:read), otherwise the app's service principal.
- Service credentials, secret scopes and Volume files: the app's service principal (no user scope exists for them).
A check that can't see an object returns "warn" (can't verify), never a false "ok".

No secret values are accepted: only the names of secret scopes, keys, connections and credentials.
"""
import ipaddress
import re
import socket
from datetime import datetime, timezone
from urllib.parse import quote

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied

SKILLS = {
    "synthetic": None,
    "A": "rtml-source-databricks-table",
    "B1": "rtml-source-kafka", "B2": "rtml-source-kafka",
    "C1": "rtml-source-kinesis", "C2": "rtml-source-kinesis",
}
REQUIRED = ["transaction_id", "customer_id", "transaction_timestamp", "transaction_amount", "is_online"]
OPTIONAL = ["merchant_id", "merchant_category", "country_code"]
# Values that look like credentials. Only names are accepted (secret scope, key, connection, credential).
SECRETISH = re.compile(r"password\s*[=:]|sasl\.jaas|PRIVATE KEY|AKIA[0-9A-Z]{16}|dapi[0-9a-f]{32}", re.I)
TABLE_RE = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")
NAME_RE = re.compile(r"[A-Za-z0-9_.-]{1,255}")
BROKER_RE = re.compile(r"[A-Za-z0-9.-]+:\d{2,5}")
REGION_RE = re.compile(r"[a-z]{2}(-gov)?-[a-z]+-\d")
ARN_RE = re.compile(r"arn:aws[a-z-]*:kinesis:[a-z0-9-]+:\d{12}:stream/[A-Za-z0-9_.-]+")


class Checks(list):
    def add(self, label, status, detail=""):
        self.append({"label": label, "status": status, "detail": detail})

    @property
    def ready(self):
        return not any(c["status"] == "fail" for c in self)


def user_client(app_client: WorkspaceClient, token: str | None):
    """(client, who): the signed-in user's client if the app forwards a user token, else the app's own."""
    if token:
        try:
            return WorkspaceClient(host=app_client.config.host, token=token, auth_type="pat"), "you"
        except Exception:
            pass
    return app_client, "the app's service principal"


def _get(client, path):
    """(json, None) or (None, 'missing' | 'denied' | 'error: ...')."""
    try:
        return client.api_client.do("GET", path), None
    except NotFound:
        return None, "missing"
    except PermissionDenied:
        return None, "denied"
    except Exception as e:
        msg = str(e)
        if "does not exist" in msg or "NOT_FOUND" in msg:
            return None, "missing"
        if "PERMISSION" in msg.upper() or "403" in msg or "scope" in msg.lower():
            return None, "denied"
        return None, f"error: {type(e).__name__}: {msg[:160]}"


# ---------------------------------------------------------------------------------------------------- checks
def _table(c, uw, who, name, label, need_cols=()):
    if not TABLE_RE.fullmatch(name or ""):
        c.add(label, "fail", "Enter a three-part name: catalog.schema.table.")
        return None
    t, err = _get(uw, f"/api/2.1/unity-catalog/tables/{quote(name, safe='.')}")
    if err == "missing":
        c.add(label, "fail", f"{name} not found, or not visible to {who}.")
        return None
    if err == "denied":
        c.add(label, "warn", f"Can't verify: {who} can't read {name}'s metadata. Check that you have SELECT on it.")
        return None
    if err:
        c.add(label, "warn", f"Can't verify: {err}")
        return None
    cols = {col["name"].lower(): (col.get("type_name") or col.get("type_text") or "") for col in t.get("columns") or []}
    c.add(label, "ok", f"{name} found ({t.get('table_type') or '?'}, {len(cols)} columns).")
    need = [x for x in need_cols if x]
    if need:
        absent = [x for x in need if x.lower() not in cols]
        c.add(f"{label}: mapped columns", "fail" if absent else "ok",
              ("Not in the table: " + ", ".join(absent)) if absent else f"All {len(need)} mapped columns exist.")
    return t, cols


def _connection(c, uw, who, name, ctype, region=None):
    label = f"Unity Catalog connection ({ctype})"
    if not NAME_RE.fullmatch(name or ""):
        c.add(label, "fail", f"Enter the name of a connection of type {ctype} (CREATE CONNECTION ... TYPE {ctype}).")
        return
    conn, err = _get(uw, f"/api/2.1/unity-catalog/connections/{quote(name, safe='')}")
    if err == "missing":
        c.add(label, "fail", f"Connection {name} not found, or not visible to {who}.")
    elif err == "denied":
        c.add(label, "warn", f"Can't verify: {who} can't read connection {name}. The run-as identity needs USE CONNECTION.")
    elif err:
        c.add(label, "warn", f"Can't verify: {err}")
    else:
        actual = conn.get("connection_type") or "?"
        if actual != ctype:
            c.add(label, "fail", f"{name} is of type {actual}, expected {ctype}.")
        else:
            c.add(label, "ok", f"{name} exists and is of type {ctype}.")
            conn_region = (conn.get("options") or {}).get("aws_region")
            if region and conn_region and conn_region != region:
                c.add("Region", "fail", f"The connection's aws_region is {conn_region}, but you entered {region}. "
                                        "The connector uses the connection's region.")


def _credential(c, uw, aw, name):
    label = "Service credential"
    if not NAME_RE.fullmatch(name or ""):
        c.add(label, "fail", "Enter the name of a Unity Catalog service credential (an IAM role).")
        return
    for client in (uw, aw):   # no user scope covers credentials: the user token is usually refused, then try the app
        cred, err = _get(client, f"/api/2.1/unity-catalog/credentials/{quote(name, safe='')}")
        if not err:
            purpose = cred.get("purpose") or "?"
            c.add(label, "ok" if purpose == "SERVICE" else "fail",
                  f"{name} exists (purpose {purpose})." + ("" if purpose == "SERVICE" else " It must be a SERVICE credential."))
            return
        if err == "missing" and client is aw:
            c.add(label, "warn", f"Can't verify: {name} isn't visible to the app. Grant it ACCESS, or check it in Catalog Explorer.")
            return
    c.add(label, "warn", f"Can't verify {name}: the app has no access to it. Check it in Catalog Explorer.")


def _secrets(c, aw, scope, keys):
    label = "Secret scope"
    if not NAME_RE.fullmatch(scope or ""):
        c.add(label, "fail", "Enter the secret scope that holds the Kafka credentials (names only, never the values).")
        return
    missing_keys = [k for k in keys if not k]
    if missing_keys:
        c.add("Secret keys", "fail", "Enter the key names inside the scope.")
    try:
        scopes = {s.name for s in aw.secrets.list_scopes()}
    except Exception as e:
        c.add(label, "warn", f"Can't verify: {type(e).__name__}")
        return
    if scope not in scopes:
        c.add(label, "fail", f"Secret scope {scope} doesn't exist.")
        return
    try:
        present = {s.key for s in aw.secrets.list_secrets(scope)}
    except Exception:
        c.add(label, "warn", f"{scope} exists; the app can't list its keys. Make sure the pipeline's run-as identity has READ on it.")
        return
    absent = [k for k in keys if k and k not in present]
    c.add(label, "fail" if absent else "ok",
          (f"Missing keys in {scope}: " + ", ".join(absent)) if absent else f"{scope} has every key.")


def _files(c, aw, paths):
    for p in paths:
        if not (p or "").startswith("/Volumes/"):
            c.add("Keystore / truststore", "fail", "Enter Volume paths (/Volumes/...).")
            continue
        try:
            aw.files.get_metadata(p)
            c.add(f"File {p}", "ok", "Exists.")
        except NotFound:
            c.add(f"File {p}", "fail", "Not found.")
        except Exception:
            c.add(f"File {p}", "warn", "Can't verify: the app has no access to this Volume.")


def _reachable(c, servers):
    """TCP connect to up to 3 brokers. Indicative only: pipelines run on serverless, whose network can differ."""
    ok, bad = [], []
    for hp in servers[:3]:
        host, port = hp.rsplit(":", 1)
        try:
            addr = ipaddress.ip_address(socket.gethostbyname(host))
            if addr.is_loopback or addr.is_link_local or addr.is_unspecified:
                bad.append(f"{hp} (address not allowed)")
                continue
            socket.create_connection((str(addr), int(port)), timeout=3).close()
            ok.append(hp)
        except Exception as e:
            bad.append(f"{hp} ({type(e).__name__})")
    if not bad:
        c.add("Brokers reachable", "ok", f"TCP connect to {', '.join(ok)} succeeded from the app. "
                                       "The pipeline runs on serverless: confirm its network path too.")
    else:
        c.add("Brokers reachable", "warn", "No TCP connection from the app to " + ", ".join(bad) + ". Private brokers "
              "need serverless private connectivity; the app's network differs from the pipeline's.")


def _history(c, uw, who, s, allow_source=False):
    mode = s("history_mode")
    if mode == "source" and allow_source:
        days = s("history_days")
        if not days.isdigit() or not 7 <= int(days) <= 365:
            c.add("History window", "fail", "Enter a number of days between 7 and 365.")
        else:
            c.add("History window", "warn" if int(days) < 30 else "ok",
                  f"{days} days" + (": under 30 days, the 30-day batch features are partial." if int(days) < 30 else "."))
    elif mode == "table":
        _table(c, uw, who, s("history_table"), "History table")
    elif mode == "synthetic":
        c.add("History", "warn", "Training keeps the synthetic 90-day history: fine for a demo, not for model-quality claims.")
    else:
        c.add("History", "fail", "Choose where the ~90 days of training history come from.")


def _labels(c, uw, who, s):
    mode = s("label_mode")
    if mode == "column":
        c.add("Labels", "ok" if s("map_is_fraud") else "fail",
              f"is_fraud comes from {s('map_is_fraud')}." if s("map_is_fraud") else "Map is_fraud to a column or field.")
    elif mode == "table":
        _table(c, uw, who, s("label_table"), "Label table",
               need_cols=[s("label_key") or "transaction_id", s("label_column") or "is_fraud"])
    elif mode == "synthetic":
        c.add("Labels", "warn", "No labels yet: training keeps the synthetic labeled history.")
    else:
        c.add("Labels", "fail", "Choose where the fraud labels come from.")


# ---------------------------------------------------------------------------------------------------- per path
def _path_a(c, uw, who, s):
    cols = [s("map_" + f) for f in REQUIRED + OPTIONAL] + ([s("map_is_fraud")] if s("label_mode") == "column" else [])
    found = _table(c, uw, who, s("source_table"), "Source table", need_cols=cols)
    if found:
        t, tcols = found
        ts_type = tcols.get(s("map_transaction_timestamp").lower(), "")
        if ts_type and "TIMESTAMP" not in ts_type.upper():
            c.add("Event time type", "warn", f"{s('map_transaction_timestamp')} is {ts_type}; the pipeline will cast it to TIMESTAMP.")
        if t.get("table_type") == "VIEW":
            c.add("Table type", "warn", "A view: the pipeline can stream it only if it's a simple view over one Delta table.")
        elif t.get("data_source_format") not in (None, "DELTA"):
            c.add("Table format", "warn", f"{t.get('data_source_format')}, not Delta: check that it can be read as a stream.")
        cdf = (t.get("properties") or {}).get("delta.enableChangeDataFeed") == "true"
        c.add("Change data feed on the source", "ok" if cdf else "warn",
              "On." if cdf else "Off: fine, the pipeline writes silver with change data feed on. Turn it on only if Feature Views should read the source directly.")
    _history(c, uw, who, s, allow_source=True)


def _path_kafka(c, uw, aw, who, path, s):
    servers = [x.strip() for x in s("bootstrap_servers").split(",") if x.strip()]
    bad = [x for x in servers if not BROKER_RE.fullmatch(x)]
    if not servers or bad:
        c.add("Bootstrap servers", "fail", "Use host:port, comma-separated" + (f" (invalid: {', '.join(bad)})" if bad else "."))
    else:
        c.add("Bootstrap servers", "ok", f"{len(servers)} broker(s).")
        _reachable(c, servers)
    c.add("Topic", "ok" if s("topic") else "fail", s("topic") or "Enter the topic, pattern or assignment.")
    fmt = s("message_format")
    if fmt not in ("json", "avro", "protobuf"):
        c.add("Message format", "fail", "Choose JSON, Avro or Protobuf.")
    elif fmt != "json" and not s("schema_registry_url"):
        c.add("Message format", "fail" if path == "B2" else "warn",
              "Avro/Protobuf needs a Confluent Schema Registry URL" + (" (set on the connection for a Stream)." if path == "B2" else ", or the schema file."))
    else:
        c.add("Message format", "ok", fmt.upper())
    if path == "B2":
        _connection(c, uw, who, s("uc_connection"), "KAFKA")
    else:
        auth = s("auth")
        if auth in ("scram-sha-512", "scram-sha-256", "plain"):
            _secrets(c, aw, s("secret_scope"), [s("secret_user_key"), s("secret_password_key")])
        elif auth == "msk-iam":
            _credential(c, uw, aw, s("service_credential"))
        elif auth == "mtls":
            _files(c, aw, [s("keystore_path"), s("truststore_path")])
            _secrets(c, aw, s("secret_scope"), [s("secret_password_key")])
        elif auth == "none":
            c.add("Authentication", "warn", "Unauthenticated brokers: acceptable for a test cluster only.")
        else:
            c.add("Authentication", "fail", "Choose how the pipeline authenticates to Kafka.")
    _history(c, uw, who, s)
    if path == "B2" and s("history_mode") == "table":
        c.add("Backfill column", "warn", "A Stream's backfill table needs a stream_record_timestamp (UTC) column; the skill adds it.")


def _path_kinesis(c, uw, aw, who, path, s):
    host = aw.config.host or ""
    if "azuredatabricks" in host or "gcp.databricks" in host:
        c.add("Cloud", "fail", "Kinesis is AWS only; this workspace isn't on AWS.")
    name, arn = s("stream_name"), s("stream_arn")
    if bool(name) == bool(arn):
        c.add("Stream", "fail", "Enter either the stream name or its ARN, not both.")
    elif arn and not ARN_RE.fullmatch(arn):
        c.add("Stream", "fail", "Not a Kinesis stream ARN (arn:aws:kinesis:<region>:<account>:stream/<name>).")
    else:
        c.add("Stream", "ok", name or arn)
    region = s("region")
    c.add("Region", "ok" if REGION_RE.fullmatch(region) else "fail", region or "Enter the AWS region, e.g. us-west-2.")
    _connection(c, uw, who, s("uc_connection"), "KINESIS", region if REGION_RE.fullmatch(region) else None)
    if s("service_credential"):
        _credential(c, uw, aw, s("service_credential"))
    c.add("Consumer mode", "ok" if s("consumer_mode") in ("polling", "efo") else "fail", s("consumer_mode") or "Choose polling or efo.")
    _history(c, uw, who, s)


def validate(path: str, values: dict, uw, aw, who: str) -> Checks:
    c = Checks()
    if path not in SKILLS:
        c.add("Path", "fail", f"Unknown path {path!r}.")
        return c
    s = lambda k: str(values.get(k) or "").strip()
    for k, v in values.items():
        if isinstance(v, str) and SECRETISH.search(v):
            c.add(f"No secrets in '{k}'", "fail", "This looks like a credential. Store it in a secret scope or a Unity Catalog "
                                                  "connection and enter only its name.")
    if path == "synthetic":
        c.add("Synthetic data", "ok", "Nothing to configure: the default generator stays.")
        return c
    missing = [f for f in REQUIRED if not s("map_" + f)]
    c.add("Contract mapping", "fail" if missing else "ok",
          ("Map: " + ", ".join(missing)) if missing else "Every required contract column is mapped.")
    _labels(c, uw, who, s)
    if path == "A":
        _path_a(c, uw, who, s)
    elif path in ("B1", "B2"):
        _path_kafka(c, uw, aw, who, path, s)
    else:
        _path_kinesis(c, uw, aw, who, path, s)
    c.add("Live burst demo", "ok" if s("burst") == "yes" else "warn",
          "The burst button and the smoke test will write test events to the source." if s("burst") == "yes"
          else "The skill hides the burst button and skips the smoke test's write-based sync check.")
    return c


def genie_prompt(path: str, config_path: str) -> str | None:
    skill = SKILLS.get(path)
    if not skill:
        return None
    return (f"Use the {skill} skill to switch the RTML fraud workshop in this Git folder to path {path}. "
            f"Read the validated config at {config_path} and use its values. Ask me only about checks marked "
            "warn or fail, show me the file-by-file plan, then apply it.")


def saved_document(path, values, checks, who_email, host, config_path):
    return {
        "version": 1,
        "path": path,
        "skill": SKILLS.get(path),
        "values": values,
        "checks": list(checks),
        "ready": checks.ready,
        "validated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "validated_by": who_email,
        "workspace": host,
        "config_path": config_path,
        "genie_prompt": genie_prompt(path, config_path),
        "docs": "docs/CUSTOMIZE_DATA_SOURCE.md",
    }
