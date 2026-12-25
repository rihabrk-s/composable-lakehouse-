"""Check that Airflow loads both DAGs as intended.

Runs inside the Airflow container, which has no pytest:

    docker compose exec -T airflow-scheduler python - < tests/integration/check_dags.py
"""

from itertools import pairwise

from airflow.dag_processing.dagbag import DagBag

EXPECTED = {
    "batch_pipeline": ["prepare_landing_files", "bronze", "silver", "gold", "report"],
    "streaming_maintenance": ["check_streaming_service", "reconcile_minutes", "compact_tables"],
}

bag = DagBag("/opt/airflow/dags")
assert not bag.import_errors, bag.import_errors
assert set(bag.dag_ids) == set(EXPECTED), bag.dag_ids
for dag_id, tasks in EXPECTED.items():
    dag = bag.dags[dag_id]
    for before, after in pairwise(tasks):
        assert dag.get_task(before).downstream_task_ids == {after}, (dag_id, before)
    assert dag.max_active_runs == 1
assert bag.dags["batch_pipeline"].get_task("report").trigger_rule == "all_done"
assert bag.dags["batch_pipeline"].get_task("silver").retries == 2
print(f"{len(EXPECTED)} DAGs are valid")
