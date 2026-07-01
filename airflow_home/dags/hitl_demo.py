from datetime import datetime, timedelta

from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task


@dag(
    dag_id="hitl_demo",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["hitl"],
)
def hitl_demo():
    @task
    def generate_value() -> str:
        return "42"

    approve = ApprovalOperator(
        task_id="approve_value",
        subject="Approve the generated value: {{ ti.xcom_pull(task_ids='generate_value') }}?",
        defaults="Reject",
        response_timeout=timedelta(minutes=10),
    )

    @task
    def on_approved():
        print("Value was approved!")

    generate_value() >> approve >> on_approved()


hitl_demo()
