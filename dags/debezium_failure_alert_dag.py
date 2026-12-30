from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="debezium_failure_alert",
    description="Notify Google Chat of failed connectors and tasks on Green, Blue and Yellow",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["debezium", "kafka", "google_chat", "monitoring"],
) as dag:
    BashOperator(
        task_id="check_connectors_and_notify",
        cwd="/opt/airflow/scripts/debezium_alert",
        # Persist delivery history on the writable logs mount alongside DNS recovery state.
        bash_command=(
            "python -u monitor.py --notify "
            "--state-file /opt/airflow/logs/.state/debezium_alert/alerted.json "
            "--initial-state-file alerted.json"
        ),
        retries=0,  # The monitor rechecks failures before each Google Chat retry.
        execution_timeout=timedelta(minutes=6),
        do_xcom_push=False,
    )
