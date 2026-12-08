"""Setup task 4: deploy the live monitor app (Lab 5d), as a job task.

Thin wrapper around app/deploy_app.py: it imports the module from the bundle's synced files (passed as
--app_dir) and calls deploy_app(), so the app source, the app.yaml rendering and the Lakebase grants stay in
one place. Runs as the job's owner, who also created the online store in the previous task, which is the
identity allowed to grant the app read access to the online tables.
"""
import argparse
import sys
from pathlib import Path

p = argparse.ArgumentParser()
for arg in ["--app_dir", "--app_name", "--catalog", "--schema", "--online_store", "--model_endpoint",
            "--feature_endpoint"]:
    p.add_argument(arg, required=True)
p.add_argument("--volume", default="landing")
a = p.parse_args()

app_dir = Path(a.app_dir)
sys.path.insert(0, str(app_dir))
import deploy_app  # noqa: E402  (app/deploy_app.py)

deploy_app.APP_DIR = app_dir   # the files to upload: the bundle's synced copy of app/
url = deploy_app.deploy_app(
    app_name=a.app_name, catalog=a.catalog, schema=a.schema, volume=a.volume, online_store=a.online_store,
    model_endpoint=a.model_endpoint, feature_endpoint=a.feature_endpoint,
)
print(f"Live monitor: {url}")
