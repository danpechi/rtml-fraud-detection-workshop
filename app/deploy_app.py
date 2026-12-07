"""Deploy the RTML live monitor (Databricks App) in any workspace. Idempotent: run it again to redeploy.

What it does
  1. Finds the Lakebase database that backs your online feature store.
  2. Renders app.template.yaml into app.yaml with your names and uploads the app to your workspace.
  3. Creates (or updates) the app with its resources: the two serving endpoints, the Lakebase
     database and the landing Volume.
  4. Deploys it, then grants the app's service principal read access to the online tables in Lakebase.

Use it from the workshop notebook (Lab 7) or from a terminal:

    python app/deploy_app.py --app-name rtml-monitor-jane --catalog main --schema rtml_workshop \
        --online-store rtml-jane-store --model-endpoint rtml-fraud-jane --feature-endpoint rtml-features-jane

Requirements: databricks-sdk >= 0.81 and psycopg[binary] >= 3.2. Run it as the person who created the online
store (the Lakebase project owner), because that identity grants access to the app's service principal.
"""
from __future__ import annotations

import argparse
import io
import os
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.apps import (
    App, AppDeployment, AppDeploymentMode, AppResource, AppResourcePostgres,
    AppResourcePostgresPostgresPermission, AppResourceServingEndpoint,
    AppResourceServingEndpointServingEndpointPermission, AppResourceUcSecurable,
    AppResourceUcSecurableUcSecurablePermission, AppResourceUcSecurableUcSecurableType)
from databricks.sdk.service.workspace import ImportFormat

APP_DIR = Path(__file__).resolve().parent
SKIP = {"__pycache__", ".databricks", "deploy_app.py", "app.template.yaml", ".gitignore"}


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


def _upload(w: WorkspaceClient, remote_dir: str, rendered_yaml: str) -> None:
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
    _upload(w, workspace_dir, yaml)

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
    if existing is None:
        app = w.apps.create_and_wait(app=App(name=app_name, description=description, resources=resources))
    else:
        app = w.apps.update(name=app_name, app=App(name=app_name, description=description, resources=resources))
        if app.compute_status and app.compute_status.state.value == "STOPPED":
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
    a = ap.parse_args()
    deploy_app(app_name=a.app_name, catalog=a.catalog, schema=a.schema, volume=a.volume, online_store=a.online_store,
               model_endpoint=a.model_endpoint, feature_endpoint=a.feature_endpoint)
