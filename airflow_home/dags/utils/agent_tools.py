import json
import urllib.parse

from pydantic_ai.toolsets import FunctionToolset

from utils.airflow_api import api_get, get_token

_LOG_CHAR_LIMIT = 8000


def get_dag_runs(dag_id: str, state: str | None = None, limit: int = 20) -> list[dict]:
    """List recent runs of a DAG, most recent first, optionally filtered by state."""
    token = get_token()
    params = [("order_by", "-run_after"), ("limit", limit)]
    if state:
        params.append(("state", state))
    query = urllib.parse.urlencode(params)
    try:
        data = api_get(token, f"/api/v2/dags/{dag_id}/dagRuns?{query}")
    except Exception as e:
        return [{"error": f"get_dag_runs failed: {e}"}]
    return [
        {
            "run_id": r.get("dag_run_id"),
            "state": r.get("state"),
            "run_after": r.get("run_after"),
            "start_date": r.get("start_date"),
            "end_date": r.get("end_date"),
        }
        for r in data.get("dag_runs", [])
    ]


def get_task_runs(dag_id: str, task_id: str, state: str | None = None, limit: int = 20) -> list[dict]:
    """List recent runs of a single task across all DAG runs, most recent first."""
    token = get_token()
    params = [("task_id", task_id), ("order_by", "-start_date"), ("limit", limit)]
    if state:
        params.append(("state", state))
    query = urllib.parse.urlencode(params)
    try:
        data = api_get(token, f"/api/v2/dags/{dag_id}/dagRuns/~/taskInstances?{query}")
    except Exception as e:
        return [{"error": f"get_task_runs failed: {e}"}]
    return [
        {
            "run_id": t.get("dag_run_id"),
            "task_id": t.get("task_id"),
            "state": t.get("state"),
            "try_number": t.get("try_number"),
            "start_date": t.get("start_date"),
            "end_date": t.get("end_date"),
        }
        for t in data.get("task_instances", [])
        if t.get("task_id") == task_id
    ]


def get_task_logs(dag_id: str, run_id: str, task_id: str, try_number: int = 1) -> str:
    """Fetch and return the log text for one task instance try, truncated to the last N chars."""
    token = get_token()
    encoded_run_id = urllib.parse.quote(run_id, safe="")
    try:
        data = api_get(
            token,
            f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances/{task_id}/logs/{try_number}",
        )
    except Exception as e:
        return f"get_task_logs failed: {e}"

    lines = []
    for entry in data.get("content", []):
        if isinstance(entry, dict):
            lines.append(entry.get("event") or json.dumps(entry))
        else:
            lines.append(str(entry))
    text = "\n".join(lines)
    if len(text) > _LOG_CHAR_LIMIT:
        text = text[-_LOG_CHAR_LIMIT:]
    return text or "(no log content returned)"


def build_history_toolset() -> FunctionToolset:
    """Build a FunctionToolset exposing DAG/task run history and log lookups to the agent."""
    toolset = FunctionToolset()
    toolset.add_function(
        get_dag_runs,
        name="get_dag_runs",
        description=(
            "List recent runs of a DAG, most recent first. Optionally filter by "
            "state (e.g. 'success', 'failed'). Use this to gauge how often the DAG "
            "has been failing or succeeding lately."
        ),
    )
    toolset.add_function(
        get_task_runs,
        name="get_task_runs",
        description=(
            "List recent runs of a single task across all DAG runs, most recent "
            "first, each with its run_id and state. Filter by state='success' to "
            "find whether and when this task last succeeded."
        ),
    )
    toolset.add_function(
        get_task_logs,
        name="get_task_logs",
        description=(
            "Fetch the logs for one task instance, identified by dag_id, run_id, "
            "task_id and try_number. run_id comes from get_task_runs. Use this to "
            "compare a failed run against an earlier successful one."
        ),
    )
    return toolset
