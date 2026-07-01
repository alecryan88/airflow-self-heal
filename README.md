# Airflow AI — Self-Healing Pipeline Demo

A local Apache Airflow 3.x environment that demonstrates AI-powered, human-in-the-loop pipeline recovery using `AgentOperator`, skills, and the Airflow REST API.

---

## Architecture

![Architecture diagram](architecture.svg)

When `flaky_pipeline` fails, its `on_failure_callback` POSTs to the Airflow REST API to trigger `retry_strategist`, which runs four tasks in sequence:

| Step | Operator | What it does |
|------|----------|--------------|
| `fetch_failure_context` | `@task` | Calls the REST API to retrieve task instance state, error logs (served from S3 when remote logging is on), and retry history. API errors are captured and included in output rather than silently swallowed. |
| `analyze_failure` | `AgentOperator` | Feeds the fetched context into an LLM (via the `retry-strategist` skill) and produces a `RetryStrategy { action, delay_minutes, reasoning }`. |
| `approve_strategy` | `ApprovalOperator` | Pauses for human approval or rejection. Default timeout: 15 min; overridable via `dag_run.conf["approval_timeout_minutes"]`. |
| `execute_strategy` | `@task` | Dispatches on `action`: triggers a DAG run (`retry_now`/`retry_later`), logs and exits (`skip`), or escalates (`alert`). Pushes a structured audit record to XCom on every path. |

---

## DAGs

| DAG | Purpose |
|-----|---------|
| `flaky_pipeline` | Simulates a failing pipeline. Controlled by the `flaky_pipeline_should_fail` variable (`true` = fail, `false` = pass). The recovery DAG is set by the `recovery_dag_id` variable (default: `retry_strategist`). |
| `retry_strategist` | AI recovery agent. Triggered by `flaky_pipeline`'s failure callback. |
| `hitl_demo` | Standalone demo of `ApprovalOperator` (human-in-the-loop). |
| `skills_demo` | Demo of `AgentSkillsToolset` with progressive skill disclosure. |
| `hello_world_ai` | Minimal `AgentOperator` example. |

---

## Skills

Skills live in `.claude/skills/<name>/SKILL.md` — a single source of truth loaded by both Claude Code (in this repo) and the Airflow agents. The DAGs (`retry_strategist.py`, `skills_demo.py`) point `AgentSkillsToolset` at this directory. Only the skill name and description are loaded at startup; full `SKILL.md` instructions are fetched on demand to keep token usage low. Each skill is a single `SKILL.md` (one skill per `name:`); there is no version selection.

| Skill | Description |
|-------|-------------|
| `retry-strategist` | Analyzes task failures and maps error patterns (429, OOM, data errors, etc.) to `retry_now`, `retry_later`, `skip`, or `alert`. |
| `airflow-explainer` | Explains Airflow concepts — DAGs, tasks, XCom, scheduling, connections, and `AgentOperator`. |

---

## Remote Logging (S3)

Task logs are shipped to S3 in addition to the local `airflow_home/logs/` directory, so failure context survives beyond the local worker. It's wired up entirely through env vars in `.env` (sourced by `./airflow.sh standalone`) — no `airflow.cfg` edits:

```bash
AIRFLOW__LOGGING__REMOTE_LOGGING=True
AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID=aws_logs
AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER=s3://airflow-ai-logs/airflow/logs
AIRFLOW_CONN_AWS_LOGS=aws://?region_name=us-east-1
```

- The `aws_logs` connection carries no embedded keys, so it uses the **default AWS credential chain** (`~/.aws/credentials`, env vars, or an instance profile).
- Requires `apache-airflow-providers-amazon` (already in `venv`) and write access to the `airflow-ai-logs` bucket.
- `fetch_failure_context` keeps reading logs through the REST API; Airflow transparently serves them from S3 once remote logging is enabled, so the recovery flow is unchanged.

---

## Shared HTTP Client

All REST API calls go through `dags/utils/airflow_api.py`:

- **Token caching** — tokens are reused for up to 23 h (expiry is 24 h); no per-call `/auth/token` round-trip.
- **Retry with backoff** — transient 429/503 errors and network timeouts are retried up to 3 times with exponential backoff.
- **Configurable base URL** — set `AIRFLOW_API_BASE` to override `http://localhost:8080`.

---

## Key Design Decisions

**All Airflow interactions use the REST API, not direct DB access.**
Airflow 3.x task workers communicate with the metadata DB via the supervisor process — direct SQLAlchemy calls from tasks or callbacks are unsupported. Everything goes through `$AIRFLOW_API_BASE/api/v2/...` with a JWT bearer token.

**Auth uses SimpleAuthManager.**
Credentials are stored in `airflow_home/simple_auth_manager_passwords.json.generated`. The `admin` password is auto-generated on first run.

**The failure callback fires in a subprocess.**
`on_failure_callback` runs outside the normal task SDK context, so SDK supervisor comms are unavailable. The HTTP approach works from any execution context.

**Cold-start bootstrap.**
On the very first run no cached token exists. The callback reads the admin password from `simple_auth_manager_passwords.json.generated`, POSTs to `/auth/token`, and caches the JWT for subsequent calls within the same process.

**SQLite is for local development only.**
The default `airflow.cfg` uses SQLite. Switch to PostgreSQL for any real workload:
```
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost/airflow
```

**Recovery DAG is configurable.**
`flaky_pipeline` reads the target recovery DAG ID from the `recovery_dag_id` Airflow Variable (default: `retry_strategist`). Swap the recovery DAG without touching the pipeline.

**Approval timeout is configurable per run.**
Pass `{"approval_timeout_minutes": 30}` in `dag_run.conf` to override the 15-minute default.

**Every decision is auditable.**
`execute_strategy` pushes `{ action, approved_at, original_dag_id, original_task_id, delay_minutes, reasoning }` to XCom, visible in the Airflow UI under the task's XCom tab.

---

## Running Locally

```bash
# Start Airflow (webserver + scheduler in one process)
./airflow.sh standalone
```

The UI is at `http://localhost:8080`. Get a token:

```bash
curl -s http://localhost:8080/auth/token \
  -X POST -H "Content-Type: application/json" \
  -d '{"username": "admin", "password": "<from simple_auth_manager_passwords.json.generated>"}'
```

Make `flaky_pipeline` fail, then trigger it:

```bash
# Set the failure flag
curl -s -X PATCH http://localhost:8080/api/v2/variables/flaky_pipeline_should_fail \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"key": "flaky_pipeline_should_fail", "value": "true"}'

# Trigger the pipeline (or use the UI)
curl -s -X POST http://localhost:8080/api/v2/dags/flaky_pipeline/dagRuns \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{}'
```
