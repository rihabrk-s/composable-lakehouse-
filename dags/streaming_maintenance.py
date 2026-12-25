"""Hourly care for the streaming tables.

The streaming application is a separate, always-on service. Airflow does not
run it: this DAG checks that it answers, corrects minutes that late events
reached after the watermark, and compacts small files.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from lakehouse.orchestration.commands import spark_job

with DAG(
    dag_id="streaming_maintenance",
    description="Check, reconcile and compact the streaming tables",
    doc_md=__doc__,
    schedule="@hourly",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["streaming", "maintenance"],
) as dag:
    check = BashOperator(
        task_id="check_streaming_service",
        # Exit code 99 marks the task, and the rest of the run, as skipped.
        bash_command="curl -sf -o /dev/null http://streaming:9108/metrics "
        "|| { echo 'The streaming service is not running'; exit 99; }",
    )
    reconcile = BashOperator(
        task_id="reconcile_minutes", bash_command=spark_job("reconcile-minutes")
    )
    compact = BashOperator(task_id="compact_tables", bash_command=spark_job("maintain"))
    check >> reconcile >> compact
