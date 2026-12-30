from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="debezium_dns_recovery",
    description="Recover DNS-failed CC_group_1_v2 and FC_group_2_v2 tasks on Green, Blue and Yellow",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    # Relaunch after an exit. @continuous reuses the last cron run's logical date.
    schedule=timedelta(seconds=10),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["debezium", "kafka", "dns", "recovery"],
) as dag:
    # Keep one watcher running. Airflow schedules a replacement if it exits.
    BashOperator(
        task_id="recover_dns_failed_tasks",
        cwd="/opt/airflow/scripts/debezium_dns_recovery",
        # The persistent logs mount is writable by the scheduler. Cleanup only removes *.log.
        bash_command=(
            "exec python -u monitor.py --apply --watch "
            "--state-file /opt/airflow/logs/.state/debezium_dns_recovery/blocked.json "
            "--initial-state-file blocked.json"
        ),
        retries=0,
        execution_timeout=None,
        do_xcom_push=False,
    )
