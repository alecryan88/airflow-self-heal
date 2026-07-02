import os
from datetime import datetime

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.toolsets.skills import AgentSkillsToolset
from airflow.sdk import dag

SKILLS_DIR = os.path.join(os.path.dirname(__file__), "..", "..", ".claude", "skills")


@dag(
    dag_id="skills_demo",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ai", "skills"],
)
def skills_demo():
    """Minimal example DAG demonstrating `AgentSkillsToolset`."""
    AgentOperator(
        task_id="ask_with_skills",
        prompt="What is XCom in Apache Airflow and when should I use it?",
        llm_conn_id="pydanticai_default",
        system_prompt="Answer the user's question using your available skills.",
        toolsets=[
            AgentSkillsToolset(sources=[SKILLS_DIR]),
        ],
    )


skills_demo()
