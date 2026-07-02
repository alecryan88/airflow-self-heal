"""
Slack interactive webhook server for Airflow HITL approval.

Receives Slack button click payloads, verifies the Slack signature, then calls
the Airflow HITL PATCH API to record the Approve/Reject response. The deferred
HITLTrigger polls for responded_at != None and resumes the DAG automatically.

Start with:
    uvicorn webhook_server:app --port 8888

Slack app setup:
    1. Enable Interactivity in your Slack app settings.
    2. Set Request URL to https://<your-public-url>/slack/actions
       (use ngrok for local dev: `ngrok http 8888`)
    3. Required OAuth scopes: chat:write, chat:write.public
"""

import hashlib
import hmac
import json
import os
import ssl
import sys
import time
import urllib.parse
import urllib.request

import certifi
from fastapi import FastAPI, HTTPException, Request, Response

_SSL_CTX = ssl.create_default_context(cafile=certifi.where())

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "airflow_home", "dags"))
from utils.airflow_api import api_patch, get_token

SLACK_SIGNING_SECRET = os.environ.get("SLACK_SIGNING_SECRET", "")
SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN", "")

app = FastAPI()


def _verify_slack_signature(body: bytes, timestamp: str, signature: str) -> bool:
    """Verify a Slack request signature and reject requests older than 5 minutes."""
    if abs(time.time() - float(timestamp)) > 300:
        return False
    basestring = f"v0:{timestamp}:{body.decode()}"
    expected = "v0=" + hmac.new(
        SLACK_SIGNING_SECRET.encode(), basestring.encode(), hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, signature)


def _slack_update(channel_id: str, message_ts: str, blocks: list) -> None:
    """Update an existing Slack message in place (used to swap buttons for a result line)."""
    data = json.dumps({"channel": channel_id, "ts": message_ts, "blocks": blocks}).encode()
    req = urllib.request.Request(
        "https://slack.com/api/chat.update",
        data=data,
        headers={
            "Authorization": f"Bearer {SLACK_BOT_TOKEN}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10, context=_SSL_CTX) as resp:
        result = json.loads(resp.read())
        if not result.get("ok"):
            print(f"[webhook_server] Slack chat.update error: {result.get('error')}")


@app.post("/slack/actions")
async def slack_actions(request: Request) -> Response:
    """Handle a Slack Approve/Reject button click: record the HITL response and update the message."""
    body = await request.body()
    timestamp = request.headers.get("X-Slack-Request-Timestamp", "")
    signature = request.headers.get("X-Slack-Signature", "")

    if SLACK_SIGNING_SECRET and not _verify_slack_signature(body, timestamp, signature):
        raise HTTPException(status_code=403, detail="Invalid Slack signature")

    form = urllib.parse.parse_qs(body.decode())
    payload = json.loads(form["payload"][0])

    action = payload["actions"][0]
    btn_data = json.loads(action["value"])

    dag_id = btn_data["dag_id"]
    encoded_run_id = urllib.parse.quote(btn_data["run_id"], safe="")
    task_id = btn_data["task_id"]
    map_index = btn_data["map_index"]
    chosen_option = btn_data["option"]

    user_name = payload.get("user", {}).get("name", "someone")
    channel_id = payload["channel"]["id"]
    message_ts = payload["message"]["ts"]
    original_blocks = payload["message"].get("blocks", [])

    try:
        token = get_token()
        api_patch(
            token,
            f"/api/v2/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            {"chosen_options": [chosen_option], "params_input": {}},
        )
    except RuntimeError as e:
        if "409" in str(e):
            return Response(content="Already responded.", media_type="text/plain", status_code=200)
        print(f"[webhook_server] api_patch error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

    emoji = "✓" if chosen_option == "Approve" else "✗"
    result_blocks = [b for b in original_blocks if b.get("type") != "actions"]
    result_blocks.append({
        "type": "section",
        "text": {"type": "mrkdwn", "text": f"*{emoji} {chosen_option}d by @{user_name}*"},
    })
    try:
        _slack_update(channel_id, message_ts, result_blocks)
    except Exception as e:
        print(f"[webhook_server] _slack_update error (non-fatal): {e}")

    return Response(content="", media_type="text/plain", status_code=200)
