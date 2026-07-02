import json
import ssl
import urllib.parse
import urllib.request

import certifi

_SSL_CTX = ssl.create_default_context(cafile=certifi.where())

from airflow.providers.standard.operators.hitl import HITLOperator
from airflow.sdk.bases.notifier import BaseNotifier
from utils.airflow_api import api_get, get_token


class SlackHITLNotifier(BaseNotifier):
    """Send a Slack Block Kit message with interactive Approve/Reject buttons for HITL tasks.

    Clicking a button POSTs to the webhook server, which calls the Airflow HITL PATCH API
    to record the response — the deferred HITLTrigger then resumes the DAG automatically.
    """

    template_fields = ("channel",)

    def __init__(
        self,
        bot_token: str,
        channel: str,
        airflow_base_url: str = "http://localhost:8080",
        webhook_base_url: str = "",
    ) -> None:
        """Store Slack credentials and Airflow URLs used to build the notification."""
        self.bot_token = bot_token
        self.channel = channel
        self.airflow_base_url = airflow_base_url
        self.webhook_base_url = webhook_base_url

    def notify(self, context) -> None:
        """Post the Approve/Reject Slack message for the given HITL task instance."""
        ti = context["ti"]
        dag_id = context["dag"].dag_id
        run_id = context["run_id"]
        task_id = context["task"].task_id
        map_index = getattr(ti, "map_index", -1)
        encoded_run_id = urllib.parse.quote(run_id, safe="")
        strategy = {}
        try:
            token = get_token()
            xcom = api_get(token, f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances/analyze_failure/xcomEntries/return_value")
            strategy = xcom.get("value") or {}
            if isinstance(strategy, str):
                strategy = json.loads(strategy)
        except Exception as e:
            self.log.warning("[SlackHITLNotifier] could not fetch strategy from API: %s", e)
        action = strategy.get("action", "unknown").upper()
        delay = strategy.get("delay_minutes", 0)
        reasoning = strategy.get("reasoning", "(no reasoning provided)")

        conf = context["dag_run"].conf
        failed_dag = conf.get("failed_dag_id", "unknown")
        failed_task = conf.get("failed_task_id", "unknown")

        airflow_url = HITLOperator.generate_link_to_ui_from_context(
            context=context,
            base_url=self.airflow_base_url,
        )

        def btn_value(option: str) -> str:
            """Build the JSON payload embedded in a button's `value` field."""
            return json.dumps({
                "dag_id": dag_id,
                "run_id": run_id,
                "task_id": task_id,
                "map_index": map_index,
                "option": option,
            })

        blocks = [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": ":rotating_light: Pipeline Recovery Approval"},
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Recommended Action:*\n`{action}`"},
                    {"type": "mrkdwn", "text": f"*Delay:*\n{delay} min"},
                    {"type": "mrkdwn", "text": f"*Failing DAG:*\n`{failed_dag}`"},
                    {"type": "mrkdwn", "text": f"*Failing Task:*\n`{failed_task}`"},
                ],
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Reasoning:*\n{reasoning}"},
            },
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "✓ Approve"},
                        "style": "primary",
                        "value": btn_value("Approve"),
                        "action_id": "hitl_approve",
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "✗ Reject"},
                        "style": "danger",
                        "value": btn_value("Reject"),
                        "action_id": "hitl_reject",
                    },
                ],
            },
            {
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": f"<{airflow_url}|View in Airflow UI>"}],
            },
        ]

        data = json.dumps({"channel": self.channel, "blocks": blocks}).encode()
        req = urllib.request.Request(
            "https://slack.com/api/chat.postMessage",
            data=data,
            headers={
                "Authorization": f"Bearer {self.bot_token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10, context=_SSL_CTX) as resp:
            result = json.loads(resp.read())
            if not result.get("ok"):
                self.log.error("[SlackHITLNotifier] Slack API error: %s", result.get("error"))
