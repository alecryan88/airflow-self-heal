from datetime import datetime
from airflow.sdk import dag, task


@dag(
    dag_id="hello_world_ai",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ai", "hello-world"],
)
def hello_world_ai():
    @task.llm(
        llm_conn_id="pydanticai_default",
        system_prompt="You are a friendly assistant. Keep replies short.",
    )
    def say_hello() -> str:
        return "Say hello world and explain what Apache Airflow is in one sentence."

    say_hello()


hello_world_ai()
