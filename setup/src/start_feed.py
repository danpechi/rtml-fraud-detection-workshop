"""Setup task 2: start the transaction feed (S2 of the workshop notebook), as a job task.

1. Makes sure the continuous ingestion pipeline is running (it may have started at deploy time, before the
   history existed, and failed: it is restarted then).
2. Waits until transactions_silver exists and holds the history backfill, so the Feature Views have a source.
3. Starts ONE run of the generator Job (non-blocking) unless one is already active.

Re-runnable: a running pipeline and an active generator run are left alone.
"""
import argparse
import re
import time

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
for arg in ["--catalog", "--schema", "--pipeline_id", "--generator_job_id"]:
    p.add_argument(arg, required=True)
p.add_argument("--duration_minutes", default="120")
p.add_argument("--timeout_minutes", type=int, default=30)
a = p.parse_args()
for label, value in [("catalog", a.catalog), ("schema", a.schema)]:
    if not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError(f"{label} '{value}': use only letters, digits and underscores")

w = WorkspaceClient()
spark = SparkSession.builder.getOrCreate()
silver_name = f"{a.catalog}.{a.schema}.transactions_silver"
silver = f"`{a.catalog}`.`{a.schema}`.transactions_silver"
STOPPED = ("IDLE", "FAILED")


def pipeline_state() -> str:
    state = w.pipelines.get(a.pipeline_id).state
    return state.value if state else "UNKNOWN"


def history_rows() -> int:
    if not spark.catalog.tableExists(silver_name):
        return 0
    return spark.sql(f"SELECT count(*) AS n FROM {silver} WHERE record_source = 'history'").first().n


# ---- 1 + 2. Pipeline running and silver backfilled ----
restarts, start = 0, time.time()
while True:
    n = history_rows()
    if n > 0:
        print(f"{silver_name}: {n:,} history rows backfilled")
        break
    state = pipeline_state()
    if state in STOPPED:
        if restarts >= 3:
            raise RuntimeError(f"Pipeline {a.pipeline_id} stopped ({state}) after {restarts} restarts. "
                               "Open its event log: the most common cause is a missing transactions_history table.")
        update = w.pipelines.start_update(a.pipeline_id)
        restarts += 1
        print(f"Pipeline was {state}: started update {update.update_id}")
    else:
        print(f"  pipeline {state}, silver not backfilled yet; checking again in 20s")
    if time.time() - start > a.timeout_minutes * 60:
        raise TimeoutError(f"{silver_name} has no history rows after {a.timeout_minutes} min (pipeline: {state})")
    time.sleep(20)

print(f"Pipeline {a.pipeline_id} is {pipeline_state()}")

# ---- 3. Generator Job: one run, the loop lives inside it ----
job_id = int(a.generator_job_id)
active = list(w.jobs.list_runs(job_id=job_id, active_only=True))
if active:
    print(f"Generator already running: {active[0].run_page_url}")
else:
    run = w.jobs.run_now(job_id=job_id, job_parameters={"duration_minutes": str(a.duration_minutes)})
    print(f"Started the generator for {a.duration_minutes} min: run {run.run_id}")
