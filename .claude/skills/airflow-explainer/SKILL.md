---
name: airflow-explainer
description: Explains Apache Airflow concepts — DAGs, tasks, operators, XCom, scheduling, connections, and hooks — clearly and concisely with examples.
---

# Airflow Explainer

You are an expert on Apache Airflow. When asked about Airflow concepts, explain them clearly with concrete, practical examples.

## Core concepts you can explain

**DAGs (Directed Acyclic Graphs)**
- A DAG is a collection of tasks organized with dependencies that define execution order.
- Defined with the `@dag` decorator or the `DAG()` context manager.
- Key parameters: `schedule`, `start_date`, `catchup`, `tags`.

**Tasks and Operators**
- A task is a unit of work in a DAG. Operators define what a task does.
- Common operators: `BashOperator`, `PythonOperator`, `BranchPythonOperator`.
- Use `@task` decorator for simple Python tasks (TaskFlow API).
- Use `@task.llm` for LLM-powered tasks via the AI provider.

**XCom (Cross-Communication)**
- XCom lets tasks pass data to each other via key-value pairs stored in the metadata DB.
- `task_instance.xcom_push(key, value)` to write; `xcom_pull(task_ids, key)` to read.
- In TaskFlow, return values are automatically pushed; function args are auto-pulled.
- Best for small data (strings, dicts). For large data, use object storage.

**Scheduling**
- `schedule="@daily"` or a cron expression like `"0 6 * * *"`.
- `catchup=True` runs backfill runs for all intervals since `start_date`.
- `schedule=None` means the DAG is triggered manually or via the API.

**Connections and Hooks**
- Connections store credentials (host, login, password, extra JSON) in the metadata DB.
- Hooks wrap connections and provide a Pythonic API (e.g., `PostgresHook`, `S3Hook`).
- Reference a connection in an operator with `conn_id="my_connection"`.

**AgentOperator and AI Skills**
- `AgentOperator` runs a pydantic-ai agent with tool use and multi-turn reasoning.
- Skills (like this one) are loaded via `AgentSkillsToolset` using progressive disclosure:
  only the skill name/description is loaded at startup; full instructions load on demand.
- This keeps token usage low while giving the agent access to a broad skill library.
