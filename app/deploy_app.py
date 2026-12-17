"""Deploy the RTML live monitor (Databricks App) in any workspace. Idempotent: run it again to redeploy.

What it does
  1. Finds the Lakebase database that backs your online feature store.
  2. Renders app.template.yaml into app.yaml with your names and uploads the app to your workspace.
  3. Creates (or updates) the app with its resources: the two serving endpoints, the Lakebase
     database and the landing Volume.
  4. Deploys it, then grants the app's service principal read access to the online tables in Lakebase.

It also writes context.json next to the app code: links to the MLflow experiment and run, the registered model,
the pipeline, jobs, tables and endpoints, the model's metrics and the feature list. The Feature store and
Architecture tabs read it. It's resolved here, as you, because the app's service principal can't read the
experiment or the jobs. Re-run this script after retraining to refresh it.

Use it from the workshop notebook (Lab 7) or from a terminal:

    python app/deploy_app.py --app-name rtml-monitor-jane --catalog main --schema rtml_workshop \
        --online-store rtml-jane-store --model-endpoint rtml-fraud-jane --feature-endpoint rtml-features-jane

Requirements: databricks-sdk >= 0.81 and psycopg[binary] >= 3.2. Run it as the person who created the online
store (the Lakebase project owner), because that identity grants access to the app's service principal.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.apps import (
    App, AppDeployment, AppDeploymentMode, AppResource, AppResourcePostgres,
    AppResourcePostgresPostgresPermission, AppResourceServingEndpoint,
    AppResourceServingEndpointServingEndpointPermission, AppResourceUcSecurable,
    AppResourceUcSecurableUcSecurablePermission, AppResourceUcSecurableUcSecurableType)
from databricks.sdk.service.workspace import ImportFormat

APP_DIR = Path(__file__).resolve().parent
SKIP = {"__pycache__", ".databricks", "deploy_app.py", "app.template.yaml", ".gitignore", "context.json"}
# User authorization for the Customize tab: read-only lookups of the customer's tables and connections, as the
# signed-in user. If the workspace refuses user scopes, the app is deployed without them and the tab checks as the
# app's service principal instead.
USER_API_SCOPES = ["catalog.tables:read", "catalog.connections:read"]

# Same default as rtml/databricks.yml (name=operator:column:window, comma-separated)
DEFAULT_STREAM_FEATURES = (
    "txn_count_1m=count:transaction_id:1m, txn_count_10m=count:transaction_id:10m, "
    "txn_count_1h=count:transaction_id:1h, txn_count_6h=count:transaction_id:6h, "
    "txn_count_24h=count:transaction_id:24h, amount_sum_10m=sum:transaction_amount:10m, "
    "amount_sum_1h=sum:transaction_amount:1h, amount_sum_24h=sum:transaction_amount:24h, "
    "amount_avg_1h=avg:transaction_amount:1h, amount_avg_24h=avg:transaction_amount:24h, "
    "amount_max_1h=max:transaction_amount:1h, amount_max_24h=max:transaction_amount:24h, "
    "amount_std_24h=std:transaction_amount:24h"
)
DEFAULT_BATCH_FEATURES = (
    "txn_count_7d=count:transaction_id:7d:1d, txn_count_30d=count:transaction_id:30d:1d, "
    "amount_avg_30d=avg:transaction_amount:30d:1d, amount_max_30d=max:transaction_amount:30d:1d, "
    "amount_std_30d=std:transaction_amount:30d:1d"
)

def parse_batch_features(spec):
    out = []
    for item in filter(None, (i.strip() for i in spec.split(","))):
        name, definition = item.split("=")
        op, column, window, slide = (s.strip() for s in definition.split(":"))
        f = parse_stream_features(f"{name}={op}:{column}:{window}")[0]
        f.update(kind="batch", window=f["window"] + f"; slide {slide}",
                 signal="Historical customer profile; daily slide, not recent burst activity")
        out.append(f)
    return out

OPS = {   # operator -> (label, what it catches)
    "count": ("Count", "Velocity: many attempts in a short time, the card-testing pattern"),
    "sum": ("Sum", "Cash-out: a lot of money spent in a short time"),
    "avg": ("Average", "The customer's usual ticket size, to compare the current amount with"),
    "min": ("Min", "Tiny test charges before a big one"),
    "max": ("Max", "One unusually large purchase"),
    "std": ("Std. deviation", "Erratic spending compared with the customer's normal pattern"),
}
UNITS = {"m": "minute", "h": "hour", "d": "day"}
REQUEST_FEATURES = [
    {"name": "transaction_amount", "kind": "request", "op": "Request field", "column": "transaction_amount",
     "window": "-", "signal": "Sent by the caller. High online amounts carry most of the synthetic label"},
    {"name": "is_online", "kind": "request", "op": "Request field", "column": "is_online",
     "window": "-", "signal": "Sent by the caller. Card-not-present transactions are the risky ones"},
]


def parse_stream_features(spec) -> list[dict]:
    """'name=op:column:window,...' (or the notebook's {name: (op, column, timedelta)}) -> feature descriptions."""
    items = []
    if isinstance(spec, dict):
        for name, (op, column, window) in spec.items():
            minutes = int(window.total_seconds() // 60)
            w = (f"{minutes // 1440}d" if minutes % 1440 == 0 and minutes > 1440   # 24 h stays "24 hours"
                 else f"{minutes // 60}h" if minutes % 60 == 0 else f"{minutes}m")
            items.append((name, op, column, w))
    else:
        for item in filter(None, (i.strip() for i in spec.split(","))):
            name, rest = item.split("=")
            op, column, w = rest.split(":")
            items.append((name.strip(), op.strip(), column.strip(), w.strip()))
    out = []
    for name, op, column, w in items:
        n, unit = int(w[:-1]), UNITS[w[-1]]
        label, signal = OPS.get(op, (op, ""))
        out.append({"name": name, "kind": "stream", "op": label, "column": column,
                    "window": f"{n} {unit}{'' if n == 1 else 's'}", "signal": signal})
    return out


def _try(fn, default=None):
    try:
        return fn()
    except Exception as e:   # a missing link shouldn't stop the deploy
        print(f"   (context: skipped {getattr(fn, '__name__', 'lookup')}: {type(e).__name__}: {str(e)[:120]})")
        return default


def build_context(w: WorkspaceClient, *, catalog: str, schema: str, volume: str, online_store: str,
                  model_endpoint: str, feature_endpoint: str, table_prefix: str, stream_features=None, batch_features=None,
                  pipeline_name: str | None = None, job_names: list[str] | None = None) -> dict:
    """Everything the app's Feature store and Architecture tabs show: names, links, model metrics, features."""
    host = w.config.host.rstrip("/")
    model_name = f"{catalog}.{schema}.fraud_detection_model"
    explore = f"{host}/explore/data"
    links = {}

    # ---- Model: champion (or latest) version -> MLflow run -> experiment and metrics
    def model_version():
        try:
            return w.model_versions.get_by_alias(model_name, "champion"), "champion"
        except Exception:
            versions = list(w.model_versions.list(model_name))
            return max(versions, key=lambda v: int(v.version)), None
    mv_alias = _try(model_version, (None, None))
    mv, alias = mv_alias
    model = {"name": model_name, "version": None, "alias": alias, "metrics": {}, "importance": {}}
    links["model"] = f"{explore}/models/{catalog}/{schema}/fraud_detection_model"
    if mv is not None:
        model["version"] = int(mv.version)
        links["model_version"] = f"{links['model']}/version/{mv.version}"
        run = _try(lambda: w.experiments.get_run(mv.run_id).run) if mv.run_id else None
        if run is not None:
            exp_id = run.info.experiment_id
            metrics = {m.key: m.value for m in (run.data.metrics or [])}
            model["metrics"] = {k: v for k, v in metrics.items() if not k.startswith("importance_")}
            model["importance"] = {k[len("importance_"):]: v for k, v in metrics.items() if k.startswith("importance_")}
            model["run_name"] = run.info.run_name
            model["experiment_name"] = _try(lambda: w.experiments.get_experiment(exp_id).experiment.name)
            links["experiment"] = f"{host}/ml/experiments/{exp_id}"
            links["run"] = f"{host}/ml/experiments/{exp_id}/runs/{run.info.run_id}"

    # Resolve the baseline paired with THIS champion, not an unrelated newer baseline alias.
    comparison = {"available": False}
    baseline = None
    if mv is not None:
        cr = _try(lambda: w.experiments.get_run(mv.run_id).run) if mv.run_id else None
        ct = {t.key: t.value for t in (cr.data.tags or [])} if cr else {}
        # UC SDK ModelVersionInfo does not expose MLflow model-version tags.
        # Pairing metadata is also recorded on the combined model's MLflow run.
        paired_version = ct.get("baseline_version")
        bmv = _try(lambda: w.model_versions.get(model_name, int(paired_version))) if paired_version else None
        if bmv and bmv.run_id:
            br = _try(lambda: w.experiments.get_run(bmv.run_id).run)
            cr = _try(lambda: w.experiments.get_run(mv.run_id).run)
            if br and cr:
                bt = {t.key: t.value for t in (br.data.tags or [])}
                ct = {t.key: t.value for t in (cr.data.tags or [])}
                bp = {p.key: p.value for p in (br.data.params or [])}
                cp = {p.key: p.value for p in (cr.data.params or [])}
                bm = {m.key: m.value for m in (br.data.metrics or []) if not m.key.startswith("importance_")}
                paired = (bt.get("comparison_id") == ct.get("comparison_id")
                          and bool(bt.get("comparison_id")) and bp.get("test_id_sha256") == cp.get("test_id_sha256")
                          and bool(bp.get("test_id_sha256"))
                          and bt.get("feature_set") == "offline_only" and ct.get("feature_set") == "online_plus_offline")
                links["baseline_run"] = f"{host}/ml/experiments/{br.info.experiment_id}/runs/{br.info.run_id}"
                links["baseline_version"] = f"{links['model']}/version/{bmv.version}"
                baseline = {"version": int(bmv.version), "metrics": bm}
                comparison = {"available": paired, "baseline": baseline, "combined": model,
                              "comparison_id": ct.get("comparison_id"), "split": "Same stratified random 80/20 holdout; seed 42"}
                if paired:
                    links["comparison_run"] = f"{host}/ml/experiments/{cr.info.experiment_id}/runs/{ct['comparison_id']}"
    endpoint = _try(lambda: w.serving_endpoints.get(model_endpoint))
    served = (endpoint.config.served_entities or []) if endpoint and endpoint.config else []
    model["deployed_versions"] = [str(e.entity_version) for e in served if e.entity_name == model_name]
    model["champion_deployed"] = str(model.get("version")) in model["deployed_versions"]

    # ---- Pipeline and jobs (optional: only when their names are given)
    resources = []
    if pipeline_name:
        p = _try(lambda: next(iter(w.pipelines.list_pipelines(filter=f"name LIKE '{pipeline_name}'")), None))
        if p is not None:
            links["pipeline"] = f"{host}/pipelines/{p.pipeline_id}"
            resources.append({"group": "Ingestion", "label": f"Pipeline {pipeline_name}", "url": links["pipeline"],
                              "detail": "Continuous SDP: Auto Loader -> bronze -> silver (change data feed on)"})
    for name in job_names or []:
        j = _try(lambda: next(iter(w.jobs.list(name=name)), None))
        if j is not None:
            url = f"{host}/jobs/{j.job_id}"
            if "generator" in name:
                links["generator_job"] = url
                detail = "Writes a JSON file of synthetic transactions into the landing Volume every second"
            elif "setup-all" in name:
                detail = "One-go setup: history, feed, Feature Views, training, serving, this app"
            else:
                links["model_job"] = url
                detail = "Feature Views + online store, training, serving endpoints, smoke test"
            resources.append({"group": "Jobs", "label": f"Job {name}", "url": url, "detail": detail})

    # ---- Unity Catalog objects and endpoints (links by name, no lookup needed)
    links.update({
        "schema": f"{explore}/{catalog}/{schema}",
        "volume": f"{explore}/volumes/{catalog}/{schema}/{volume}",
        "history": f"{explore}/{catalog}/{schema}/transactions_history",
        "bronze": f"{explore}/{catalog}/{schema}/transactions_raw",
        "silver": f"{explore}/{catalog}/{schema}/transactions_silver",
        "model_endpoint": f"{host}/ml/endpoints/{model_endpoint}",
        "feature_endpoint": f"{host}/ml/endpoints/{feature_endpoint}",
    })

    # ---- Code: where training happens, in the copy of the repo this app is deployed from (for the setup job,
    # the bundle's deployed files: the exact code its `train` task ran)
    repo = APP_DIR.parent.as_posix()
    if repo.startswith("/Workspace/"):
        for key, rel, route in [("training_code", "rtml/src/train_and_register.py", "/editor/files/"),
                                ("training_notebook", "notebooks/01_Workshop_Step_by_Step", "/#notebook/")]:
            status = _try(lambda: w.workspace.get_status(f"{repo}/{rel}"))
            if status is not None and status.object_id:
                links[key] = f"{host}{route}{status.object_id}"
    resources += [
        {"group": "Data", "label": f"Volume {catalog}.{schema}.{volume}", "url": links["volume"],
         "detail": "Landing zone for the JSON files"},
        {"group": "Data", "label": "transactions_history", "url": links["history"],
         "detail": "90 days of labeled synthetic transactions (the training base)"},
        {"group": "Data", "label": "transactions_raw (bronze)", "url": links["bronze"], "detail": "The files as they arrived"},
        {"group": "Data", "label": "transactions_silver", "url": links["silver"],
         "detail": "History + live events. Source of every Feature View and of the training labels"},
        {"group": "Features", "label": f"Schema {catalog}.{schema}", "url": links["schema"],
         "detail": "The Feature Views are registered here, next to the tables and the model"},
        {"group": "Model", "label": f"Model {model_name}", "url": links.get("model_version", links["model"]),
         "detail": f"Unity Catalog model, served version {model['version']}" if model["version"] else "Unity Catalog model"},
    ]
    if "training_code" in links:
        resources.append({"group": "Model", "label": "Training code rtml/src/train_and_register.py", "url": links["training_code"],
                          "detail": "The job's train task: point-in-time training set, paired comparison, registration"})
    if "training_notebook" in links:
        resources.append({"group": "Model", "label": "Workshop notebook, Lab 3", "url": links["training_notebook"],
                          "detail": "The same training, step by step"})
    if "experiment" in links:
        resources += [
            {"group": "Model", "label": f"MLflow experiment {model.get('experiment_name') or ''}".strip(),
             "url": links["experiment"], "detail": "Every training run, its metrics and the logged model"},
            {"group": "Model", "label": f"MLflow run {model.get('run_name') or ''}".strip(), "url": links["run"],
             "detail": "The run behind the served version: metrics, parameters, feature lineage"},
        ]
    resources += [
        {"group": "Serving", "label": f"Model endpoint {model_endpoint}", "url": links["model_endpoint"],
         "detail": "Scores a transaction; looks the live features up in the online store by itself"},
        {"group": "Serving", "label": f"Feature endpoint {feature_endpoint}", "url": links["feature_endpoint"],
         "detail": "Returns the raw live feature values for a customer"},
    ]

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "host": host,
        "names": {"catalog": catalog, "schema": schema, "online_store": online_store, "table_prefix": table_prefix,
                  "model_endpoint": model_endpoint, "feature_endpoint": feature_endpoint, "model": model_name},
        "model": model,
        "features": REQUEST_FEATURES + parse_batch_features(DEFAULT_BATCH_FEATURES if batch_features is None else batch_features)
                    + parse_stream_features(stream_features or DEFAULT_STREAM_FEATURES),
        "comparison": comparison,
        "links": links,
        "resources": resources,
    }


def _lakebase_database(w: WorkspaceClient, project: str, catalog: str, branch: str) -> tuple[str, str]:
    """Return (branch resource name, database resource name) for the Postgres database named after the catalog."""
    branch_name = f"projects/{project}/branches/{branch}"
    dbs = list(w.postgres.list_databases(parent=branch_name))
    for d in dbs:
        if d.status and d.status.postgres_database == catalog:
            return branch_name, d.name
    found = [d.status.postgres_database for d in dbs if d.status]
    raise RuntimeError(
        f"No Postgres database named '{catalog}' in {branch_name} (found: {found}). "
        "Finish Lab 3 first: materializing the Feature Views is what creates the online tables.")


def _upload(w: WorkspaceClient, remote_dir: str, rendered_yaml: str, context: dict | None = None) -> None:
    w.workspace.mkdirs(remote_dir)
    for path in sorted(APP_DIR.rglob("*")):
        rel = path.relative_to(APP_DIR)
        if path.is_dir() or any(part in SKIP for part in rel.parts):
            continue
        if rel.parent.as_posix() != ".":
            w.workspace.mkdirs(f"{remote_dir}/{rel.parent.as_posix()}")
        w.workspace.upload(f"{remote_dir}/{rel.as_posix()}", io.BytesIO(path.read_bytes()),
                           format=ImportFormat.RAW, overwrite=True)
    w.workspace.upload(f"{remote_dir}/app.yaml", io.BytesIO(rendered_yaml.encode()),
                       format=ImportFormat.RAW, overwrite=True)
    if context is not None:
        w.workspace.upload(f"{remote_dir}/context.json", io.BytesIO(json.dumps(context, indent=2).encode()),
                           format=ImportFormat.RAW, overwrite=True)


def _grant(w: WorkspaceClient, *, endpoint: str, host: str, database: str, schema: str, sp_client_id: str) -> None:
    """Let the app's Postgres role (named after its service principal) read the online tables."""
    import psycopg
    me = w.current_user.me().user_name
    for attempt in range(12):   # the role appears a few seconds after the postgres resource is attached
        token = w.postgres.generate_database_credential(endpoint=endpoint).token
        try:
            with psycopg.connect(host=host, dbname=database, user=me, password=token, sslmode="require",
                                 autocommit=True) as conn:
                conn.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{sp_client_id}"')
                conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{sp_client_id}"')
                conn.execute(f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{schema}" GRANT SELECT ON TABLES TO "{sp_client_id}"')
            return
        except psycopg.errors.UndefinedObject:
            time.sleep(5)
        except psycopg.errors.InsufficientPrivilege as e:
            raise RuntimeError(f"{me} isn't allowed to grant on {database}.{schema}. Re-run as the person who "
                               f"created the online store, or run the GRANTs by hand (see README).") from e
    raise RuntimeError(f"Postgres role {sp_client_id} never appeared. Check the app's postgres resource, then re-run.")


def deploy_app(*, app_name: str, catalog: str, schema: str, online_store: str, model_endpoint: str,
               feature_endpoint: str, volume: str = "landing", table_prefix: str = "fraud_stream_online",
               branch: str = "production", workspace_dir: str | None = None,
               stream_features=None, batch_features=None, pipeline_name: str | None = None, job_names: list[str] | None = None,
               w: WorkspaceClient | None = None) -> str:
    w = w or WorkspaceClient()
    me = w.current_user.me().user_name
    workspace_dir = workspace_dir or f"/Workspace/Users/{me}/{app_name}"
    endpoint = f"projects/{online_store}/branches/{branch}/endpoints/primary"

    print("1/5 Looking up the Lakebase database ...")
    branch_name, database_name = _lakebase_database(w, online_store, catalog, branch)
    host = w.postgres.get_endpoint(name=endpoint).status.hosts.host

    print("2/5 Uploading the app to", workspace_dir)
    yaml = (APP_DIR / "app.template.yaml").read_text()
    for key, value in {"__LAKEBASE_PROJECT__": online_store, "__LAKEBASE_DATABASE__": catalog, "__SCHEMA__": schema,
                       "__TABLE_PREFIX__": table_prefix, "__CATALOG__": catalog, "__VOLUME__": volume}.items():
        yaml = yaml.replace(key, value)
    context = build_context(
        w, catalog=catalog, schema=schema, volume=volume, online_store=online_store, model_endpoint=model_endpoint,
        feature_endpoint=feature_endpoint, table_prefix=table_prefix, stream_features=stream_features, batch_features=batch_features,
        pipeline_name=pipeline_name, job_names=job_names)
    _upload(w, workspace_dir, yaml, context)

    print("3/5 Creating / updating the app and its resources ...")
    Q = AppResourceServingEndpointServingEndpointPermission.CAN_QUERY
    resources = [
        AppResource(name="model-endpoint", serving_endpoint=AppResourceServingEndpoint(name=model_endpoint, permission=Q)),
        AppResource(name="feature-endpoint", serving_endpoint=AppResourceServingEndpoint(name=feature_endpoint, permission=Q)),
        AppResource(name="postgres", postgres=AppResourcePostgres(
            branch=branch_name, database=database_name,
            permission=AppResourcePostgresPostgresPermission.CAN_CONNECT_AND_CREATE)),
        AppResource(name="landing-volume", uc_securable=AppResourceUcSecurable(
            securable_full_name=f"{catalog}.{schema}.{volume}",
            securable_type=AppResourceUcSecurableUcSecurableType.VOLUME,
            permission=AppResourceUcSecurableUcSecurablePermission.WRITE_VOLUME)),
    ]
    description = "Live view of the Lakebase online store plus a fraud-score simulator (RTML workshop)"
    existing = next((a for a in w.apps.list() if a.name == app_name), None)

    def spec(scopes):
        return App(name=app_name, description=description, resources=resources, **({"user_api_scopes": scopes} if scopes else {}))

    def create_or_update(scopes):
        if existing is None:
            return w.apps.create_and_wait(app=spec(scopes))
        return w.apps.update(name=app_name, app=spec(scopes))

    try:
        app = create_or_update(USER_API_SCOPES)
    except Exception as e:   # user authorization not enabled in this workspace, or an older SDK
        print(f"   User authorization unavailable ({type(e).__name__}: {str(e)[:160]}); "
              "the Customize tab will check as the app's service principal.")
        existing = next((a for a in w.apps.list() if a.name == app_name), None)   # a failed create may have left it
        app = create_or_update(None)
    if existing is not None and app.compute_status and app.compute_status.state.value == "STOPPED":
        w.apps.start_and_wait(app_name)

    print("4/5 Deploying ...")
    w.apps.deploy_and_wait(app_name, app_deployment=AppDeployment(
        source_code_path=workspace_dir, mode=AppDeploymentMode.SNAPSHOT))
    app = w.apps.get(app_name)

    print("5/5 Granting the app's service principal read access to the online tables ...")
    _grant(w, endpoint=endpoint, host=host, database=catalog, schema=schema, sp_client_id=app.service_principal_client_id)
    print("Done:", app.url)
    return app.url


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    env = os.environ.get
    ap.add_argument("--app-name", default=env("APP_NAME"), required=not env("APP_NAME"))
    ap.add_argument("--catalog", default=env("BUNDLE_VAR_catalog"), required=not env("BUNDLE_VAR_catalog"))
    ap.add_argument("--schema", default=env("BUNDLE_VAR_schema", "rtml_workshop"))
    ap.add_argument("--volume", default=env("BUNDLE_VAR_volume", "landing"))
    ap.add_argument("--online-store", default=env("ONLINE_STORE_NAME"), required=not env("ONLINE_STORE_NAME"))
    ap.add_argument("--model-endpoint", default=env("BUNDLE_VAR_endpoint_name"), required=not env("BUNDLE_VAR_endpoint_name"))
    ap.add_argument("--feature-endpoint", default=env("BUNDLE_VAR_feature_endpoint_name"),
                    required=not env("BUNDLE_VAR_feature_endpoint_name"))
    # Optional, for the app's Feature store and Architecture tabs
    ap.add_argument("--stream-features", default=env("BUNDLE_VAR_stream_features"))
    ap.add_argument("--pipeline-name", default=env("BUNDLE_VAR_pipeline_name"))
    ap.add_argument("--job-name", action="append", dest="job_names",
                    help="a job to link from the app (repeat the flag for several)")
    ap.add_argument("--batch-features", default=DEFAULT_BATCH_FEATURES)
    a = ap.parse_args()
    deploy_app(app_name=a.app_name, catalog=a.catalog, schema=a.schema, volume=a.volume, online_store=a.online_store,
               model_endpoint=a.model_endpoint, feature_endpoint=a.feature_endpoint,
               stream_features=a.stream_features, batch_features=a.batch_features, pipeline_name=a.pipeline_name,
               job_names=a.job_names or ([env("BUNDLE_VAR_job_name")] if env("BUNDLE_VAR_job_name") else None))
