"""
Flaky pipeline that simulates a recoverable failure.

Controlled by the `flaky_pipeline_should_fail` Airflow variable:
  - "true"  → transform raises a 429-style ConnectionError
  - "false" → pipeline succeeds end-to-end

On any task failure, `trigger_recovery_dag` fires as an `on_failure_callback`
and POSTs a new run of whatever DAG is named in the `recovery_dag_id` variable
(default: "retry_strategist"). Decoupling the target via a Variable means the
recovery DAG can be swapped without touching this file.
"""

import json
from datetime import datetime

from airflow.models import Variable
from airflow.sdk import dag, task

from utils.airflow_api import api_post, get_token


def trigger_recovery_dag(context):
    """Failure callback: trigger the recovery DAG via REST API.

    Runs in a subprocess outside the normal task SDK context, so it cannot use
    SDK supervisor comms — HTTP is the only reliable approach. The recovery DAG
    ID is read from the `recovery_dag_id` Airflow Variable so it can be changed
    without modifying this file.
    """
    ti = context["ti"]
    dag_run = context["dag_run"]

    try:
        token = get_token()
    except Exception as e:
        print(f"[trigger_recovery_dag] failed to get auth token: {e}")
        return

    recovery_dag_id = Variable.get("recovery_dag_id", default_var="retry_strategist")

    payload = {
        "dag_run_id": f"{recovery_dag_id}_{dag_run.run_id}_{ti.task_id}",
        "logical_date": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "conf": {
            "failed_task_id": ti.task_id,
            "failed_dag_id": ti.dag_id,
            "failed_run_id": dag_run.run_id,
            "try_number": ti.try_number,
        },
    }

    try:
        result = api_post(token, f"/api/v2/dags/{recovery_dag_id}/dagRuns", payload)
        print(f"[trigger_recovery_dag] triggered {recovery_dag_id}: {result.get('dag_run_id')}")
    except Exception as e:
        print(f"[trigger_recovery_dag] failed to trigger {recovery_dag_id}: {e}")


@dag(
    dag_id="flaky_pipeline",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["demo", "self-healing"],
)
def flaky_pipeline():
    """Simulated ETL pipeline used to demonstrate self-healing recovery."""

    @task
    def extract():
        """Pull rows from the upstream source (simulated)."""
        print("Extracting data from source...")
        return {"rows": 1000}

    @task(on_failure_callback=trigger_recovery_dag)
    def transform(data):
        """Simulate a 429-style rate-limit failure when the demo flag is set."""
        should_fail = Variable.get("flaky_pipeline_should_fail", default_var="true").lower() == "true"
        if should_fail:
            raise ConnectionError(
                "Upstream API rate limit exceeded (429). "
                "Retry after 60 seconds."
            )
        print("Transform succeeded.")
        return data

    @task(on_failure_callback=trigger_recovery_dag)
    def load(data):
        """Write transformed rows to the warehouse (simulated)."""
        print(f"Loading {data['rows']} rows to warehouse.")

    extracted = extract()
    transformed = transform(extracted)
    load(transformed)


flaky_pipeline()
