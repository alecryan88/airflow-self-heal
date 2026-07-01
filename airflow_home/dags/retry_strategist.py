"""
AI-powered retry strategist with human-in-the-loop approval.

Triggered automatically by flaky_pipeline's on_failure_callback. The DAG:
  1. Fetches failure context (task state, error message, retry history) via REST API.
  2. Passes context to Claude via AgentOperator to get a structured RetryStrategy.
  3. Presents the recommendation to a human for approval (15-min default timeout).
  4. Executes the approved strategy: retry now/later, skip, or alert.

The approval timeout can be overridden per-run via dag_run.conf["approval_timeout_minutes"].
An audit record is pushed to XCom by execute_strategy so every decision is traceable.
"""

import json
import os
import urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import BaseModel

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.toolsets.skills import AgentSkillsToolset
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task

from notifiers.slack_hitl import SlackHITLNotifier
from utils.agent_tools import build_history_toolset
from utils.airflow_api import api_get, api_post, get_token

SKILLS_DIR = os.path.join(os.path.dirname(__file__), "..", "..", ".claude", "skills")


class RetryStrategy(BaseModel):
    """Structured output from the LLM analysis step."""

    action: Literal["retry_now", "retry_later", "skip", "alert"]
    delay_minutes: int
    reasoning: str


@dag(
    dag_id="retry_strategist",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["self-healing", "ai", "hitl"],
)
def retry_strategist():
    """Analyze a pipeline failure with Claude and propose a human-approved recovery strategy."""

    @task
    def fetch_failure_context(**context) -> str:
        """Collect task state, error message, and retry history from the Airflow REST API.

        Returns a formatted string summarising the failure; this is pushed to XCom
        automatically by the TaskFlow API and pulled into the AgentOperator prompt
        via Jinja2.  API errors are logged and surfaced in the output rather than
        silently swallowed, so the LLM always receives an honest description of what
        went wrong — even if that description is an API failure notice.
        """
        conf = context["dag_run"].conf
        dag_id = conf["failed_dag_id"]
        task_id = conf["failed_task_id"]
        run_id = conf["failed_run_id"]
        try_number = conf.get("try_number", 1)

        token = get_token()
        encoded_run_id = urllib.parse.quote(run_id, safe="")

        ti = api_get(token, f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances/{task_id}")

        error_message = "(could not retrieve logs)"
        try:
            logs = api_get(
                token,
                f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances/{task_id}/logs/{try_number}",
            )
            for entry in logs.get("content", []):
                if entry.get("level") == "error" and "error_detail" in entry:
                    for detail in entry["error_detail"]:
                        error_message = f"{detail.get('exc_type')}: {detail.get('exc_value')}"
                        break
        except Exception as e:
            error_message = f"(log fetch failed: {e})"
            print(f"[fetch_failure_context] could not retrieve task logs: {e}")

        history = []
        try:
            hist = api_get(
                token,
                f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances/{task_id}/tries",
            )
            history = [
                {
                    "try_number": h["try_number"],
                    "state": h["state"],
                    "start_date": h.get("start_date"),
                    "end_date": h.get("end_date"),
                }
                for h in hist.get("task_instances", [])
            ]
        except Exception as e:
            history = [{"error": f"history fetch failed: {e}"}]
            print(f"[fetch_failure_context] could not retrieve retry history: {e}")

        return (
            f"DAG: {dag_id}\n"
            f"Task: {task_id}\n"
            f"Run ID: {run_id}\n"
            f"Attempt: {try_number} of {ti.get('max_tries', 0) + 1}\n"
            f"State: {ti.get('state')}\n"
            f"Error: {error_message}\n"
            f"Retry history: {json.dumps(history)}"
        )

    failure_context = fetch_failure_context()

    analyze = AgentOperator(
        task_id="analyze_failure",
        prompt=(
            "A task failed in an Airflow pipeline. Here is the immediate context:\n\n"
            "{{ ti.xcom_pull(task_ids='fetch_failure_context') }}\n\n"
            "Recommend a recovery strategy."
        ),
        llm_conn_id="pydanticai_default",
        system_prompt=(
            "You are an Airflow pipeline health agent. You have tools to inspect "
            "recent DAG runs, a task's run history, and task logs over the REST "
            "API. Analyze the failure, investigate as much as you judge necessary, "
            "and return a structured RetryStrategy recommendation."
        ),
        output_type=RetryStrategy,
        toolsets=[AgentSkillsToolset(sources=[SKILLS_DIR]), build_history_toolset()],
    )

    approve = ApprovalOperator(
        task_id="approve_strategy",
        subject=(
            "Retry Strategist recommends: "
            "{{ ti.xcom_pull(task_ids='analyze_failure')['action'] | upper }} "
            "(delay: {{ ti.xcom_pull(task_ids='analyze_failure')['delay_minutes'] }} min)\n"
            "Reason: {{ ti.xcom_pull(task_ids='analyze_failure')['reasoning'] }}\n\n"
            "Approve to execute this strategy against "
            "{{ dag_run.conf['failed_dag_id'] }}.{{ dag_run.conf['failed_task_id'] }}?"
        ),
        defaults="Reject",
        response_timeout=timedelta(minutes=15),
        notifiers=[
            SlackHITLNotifier(
                bot_token=os.environ.get("SLACK_BOT_TOKEN", ""),
                channel=os.environ.get("SLACK_HITL_CHANNEL", "#pipeline-alerts"),
                airflow_base_url=os.environ.get("AIRFLOW_API_BASE", "http://localhost:8080"),
                webhook_base_url=os.environ.get("SLACK_WEBHOOK_BASE_URL", ""),
            )
        ],
    )

    @task
    def execute_strategy(**context):
        """Execute the approved recovery strategy and push an audit record to XCom.

        Audit record shape: {"action", "approved_at", "original_dag_id", "original_task_id",
        "delay_minutes", "reasoning"}.  This is available to downstream systems via
        ti.xcom_pull(task_ids='execute_strategy').
        """
        ti = context["ti"]
        strategy = ti.xcom_pull(task_ids="analyze_failure")
        conf = context["dag_run"].conf
        action = strategy["action"]
        delay_minutes = strategy.get("delay_minutes", 0)
        original_dag_id = conf["failed_dag_id"]
        original_task_id = conf["failed_task_id"]

        token = get_token()
        approved_at = datetime.now(timezone.utc).isoformat()

        if action in ("retry_now", "retry_later"):
            run_after = datetime.now(timezone.utc)
            if delay_minutes > 0:
                run_after += timedelta(minutes=delay_minutes)

            api_post(
                token,
                f"/api/v2/dags/{original_dag_id}/dagRuns",
                {
                    "logical_date": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "run_after": run_after.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "conf": {},
                },
            )
            label = "immediately" if delay_minutes == 0 else f"in {delay_minutes} minutes"
            print(f"[execute_strategy] re-triggered {original_dag_id} {label}.")

        elif action == "skip":
            print(
                f"[execute_strategy] skipping retry of {original_dag_id}.{original_task_id}. "
                f"Reason: {strategy['reasoning']}"
            )
        elif action == "alert":
            print(
                f"[execute_strategy] ALERT: manual intervention required for "
                f"{original_dag_id}.{original_task_id}. Reason: {strategy['reasoning']}"
            )

        return {
            "action": action,
            "approved_at": approved_at,
            "original_dag_id": original_dag_id,
            "original_task_id": original_task_id,
            "delay_minutes": delay_minutes,
            "reasoning": strategy.get("reasoning"),
        }

    failure_context >> analyze >> approve >> execute_strategy()


retry_strategist()
