"""Daily batch pipeline: landing files to Bronze, Silver and Gold.

Airflow only orders, retries and records the steps; Spark does the processing.
Every step replaces or merges its output, so any task or whole run can be
repeated. To reprocess a date, trigger the DAG with that ``batch_date``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

from lakehouse.orchestration.commands import generate_batch, spark_job

# By default a run processes the day before it was due.
BATCH_ID = "{{ params.batch_date or macros.ds_add(dag_run.run_after | ds, -1) }}"
RUN_ARGS = (f"--batch-id '{BATCH_ID}'", "--run-id '{{ run_id }}'")

with DAG(
    dag_id="batch_pipeline",
    description="Landing files to Bronze, Silver and Gold",
    doc_md=__doc__,
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,  # two runs would compete for the same small cluster
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=30),
    },
    params={
        "batch_date": Param(
            None, type=["null", "string"], format="date", description="Date to (re)process"
        ),
        "days": Param(1, type="integer", minimum=1, maximum=365, description="Days of history"),
        "generate": Param(True, type="boolean", description="Create synthetic files first"),
    },
    tags=["batch", "medallion"],
) as dag:
    prepare = BashOperator(
        task_id="prepare_landing_files",
        bash_command="{% if params.generate %}"
        + generate_batch(BATCH_ID, "{{ params.days }}")
        + "{% else %}echo 'Using the files already in the landing directory'{% endif %}",
    )
    bronze = BashOperator(task_id="bronze", bash_command=spark_job("bronze", *RUN_ARGS))
    silver = BashOperator(task_id="silver", bash_command=spark_job("silver", *RUN_ARGS))
    gold = BashOperator(task_id="gold", bash_command=spark_job("gold", *RUN_ARGS))
    report = BashOperator(
        task_id="report",
        bash_command=spark_job("report", *RUN_ARGS),
        # Runs after failures too. It fails itself when a step is missing, so
        # the DAG run cannot end as a success by accident.
        trigger_rule="all_done",
        retries=0,
    )
    prepare >> bronze >> silver >> gold >> report
