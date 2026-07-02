# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A local Apache Airflow 3.1 environment demonstrating AI-powered, human-in-the-loop self-healing pipelines. The core flow: a pipeline fails → its failure callback triggers an AI recovery DAG → the AI proposes a retry strategy → a human approves/rejects via Slack → the strategy executes.

## Running locally

```bash
./airflow.sh standalone      # starts Airflow (webserver + scheduler) AND the Slack webhook server on :8888
./airflow.sh <any-cmd>       # runs any airflow CLI command with AIRFLOW_HOME + venv on PATH
```

`airflow.sh` sets `AIRFLOW_HOME` to `./airflow_home`, prepends `./venv/bin` to PATH, and (for `standalone` only) sources `.env` and launches `uvicorn webhook_server:app --port 8888` as a background process tied to the script's lifetime. Always invoke airflow through this script (or with `AIRFLOW_HOME` set) — never bare `airflow`.

UI is at `http://localhost:8080`. The admin password is auto-generated into `airflow_home/simple_auth_manager_passwords.json.generated` on first run.

There is no test suite, linter, or build step. Validate DAG changes by importing them (`./airflow.sh dags list`) or triggering runs via the UI/REST API.

## Triggering the demo

See README.md for the full curl sequence. Summary: set the `flaky_pipeline_should_fail` Variable to `"true"`, then trigger `flaky_pipeline`. Its failure callback POSTs a new `retry_strategist` run.

## Architecture

**Everything talks to Airflow over the REST API (`/api/v2/...`), never the metadata DB directly.** Airflow 3.x task workers reach the DB only through the supervisor process, so SQLAlchemy from tasks/callbacks is unsupported. This is the single most important constraint in the codebase.

- `airflow_home/dags/utils/airflow_api.py` — the shared HTTP client every DAG, callback, and the webhook server imports. Handles JWT token caching (`get_token`, 23h TTL, reads the generated password file on cold start) and retry-with-backoff (`api_get`/`api_post`/`api_patch`, retries 429/503/timeouts 3× with exponential backoff). Base URL overridable via `AIRFLOW_API_BASE`.
- `airflow_home/dags/flaky_pipeline.py` — simulated ETL. `transform` raises a 429-style error when the `flaky_pipeline_should_fail` Variable is `"true"`. `trigger_recovery_dag` is an `on_failure_callback` that runs in a subprocess (no task SDK context available — hence HTTP) and POSTs a run of `retry_strategist`, passing failure metadata in `conf`.
- `airflow_home/dags/retry_strategist.py` — the recovery agent. Four sequential tasks: `fetch_failure_context` (REST API → formatted string) → `analyze_failure` (`AgentOperator` + skills → `RetryStrategy` pydantic model) → `approve_strategy` (`ApprovalOperator`, 15-min default timeout, overridable per-run via `dag_run.conf["approval_timeout_minutes"]`, sends Slack notification) → `execute_strategy` (dispatches on `action`, pushes an audit record to XCom). Cross-task data flows via Jinja `ti.xcom_pull(...)` in operator templates.
- `airflow_home/dags/notifiers/slack_hitl.py` — `SlackHITLNotifier` (a `BaseNotifier`) posts a Block Kit message with Approve/Reject buttons. It re-fetches the analysis result from XCom via REST API at notify time.
- `webhook_server.py` — standalone FastAPI app receiving Slack button clicks. Verifies the Slack signature, then PATCHes the Airflow HITL API (`.../hitlDetails`) to record the response; the deferred `HITLTrigger` polls and resumes the DAG. It imports `utils.airflow_api` by inserting `airflow_home/dags` onto `sys.path`.

The other DAGs are minimal examples: `hello_world_ai` (`@task.llm`), `skills_demo` (`AgentSkillsToolset`), `hitl_demo` (`ApprovalOperator` alone).

## Skills

Skills live in `.claude/skills/<name>/` — the single source of truth, loaded by both Claude Code (in this repo) and the Airflow agents. The DAGs (`retry_strategist.py`, `skills_demo.py`) set `SKILLS_DIR = <dag>/../../.claude/skills` and pass it to `AgentSkillsToolset(sources=[SKILLS_DIR])`. Only name + description load at startup; full `SKILL.md` instructions are fetched on demand. Two skills exist: `retry-strategist` and `airflow-explainer`.

Each skill is a single `SKILL.md` (one skill per `name:`). The toolset globs `**/SKILL.md` and registers every match, so don't add nested copies under a skill folder — they'd register as duplicate skills. There is no version selection.

## LLM / connections

- `AgentOperator` and `@task.llm` use the `llm_conn_id="pydanticai_default"` Airflow connection, backed by pydantic-ai. `ANTHROPIC_API_KEY` comes from `.env`. When building AI features, default to the latest Claude models (see the `claude-api` skill).
- `.env` (not committed; gitignore it if not already) holds `ANTHROPIC_API_KEY`, `AIRFLOW_CONN_AIRFLOW_METADATA`, the Slack vars (`SLACK_BOT_TOKEN`, `SLACK_SIGNING_SECRET`, `SLACK_HITL_CHANNEL`, `SLACK_WEBHOOK_BASE_URL`), and the S3 remote-logging vars (see below). Slack interactivity needs a public URL for the webhook (`ngrok http 8888` for local dev).

## Remote logging (S3)

Task logs are written to S3, not just the local `airflow_home/logs/`. This is configured entirely through env vars in `.env` (sourced by `airflow.sh standalone`), so `airflow.cfg` stays untouched (`remote_logging = False` there is overridden by the env var at runtime):

- `AIRFLOW__LOGGING__REMOTE_LOGGING=True`
- `AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID=aws_logs`
- `AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER=s3://airflow-ai-logs/airflow/logs`
- `AIRFLOW_CONN_AWS_LOGS=aws://?region_name=us-east-1` — defines the `aws_logs` connection with no embedded keys, so it falls back to the default AWS credential chain (`~/.aws/credentials`, instance profile, etc.).

Requires the `apache-airflow-providers-amazon` package (installed in `venv`) and AWS credentials with write access to the `airflow-ai-logs` bucket. `retry_strategist`'s `fetch_failure_context` reads logs through the REST API (`.../taskInstances/.../logs/{try_number}`), which transparently serves them from S3 once remote logging is on — the recovery flow needs no changes.

## Gotchas

- The `retry-strategist` skill directs the model to the REST-API-backed tools (`get_dag_runs`, `get_task_runs`, `get_task_logs` from `build_history_toolset`) plus the failure context in the prompt. It must never reference the metadata DB directly — Airflow 3.x task workers can't reach it.
- SQLite is the default backend (local dev only). Switch `sql_alchemy_conn` to PostgreSQL for real workloads.
