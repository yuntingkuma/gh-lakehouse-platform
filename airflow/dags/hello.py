from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "hello",
    schedule="@daily",
    start_date=datetime(2026, 11, 24),
    catchup=False,
    tags=["gh-lakehouse"],
) as dag:
    BashOperator(
        task_id="print_date",
        bash_command="date",
    )
