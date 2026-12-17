"""Checks the real DAG file with Airflow. Skipped automatically where Airflow is not installed (for example the Ubuntu venv)."""
import os, pytest
DagBag = pytest.importorskip("airflow.dag_processing.dagbag").DagBag
DAGS = os.path.join(os.path.dirname(__file__), "..", "airflow", "dags")

def test_dag_structure():
    bag = DagBag(DAGS); assert not bag.import_errors, bag.import_errors
    d = bag.dags["kidsmart_ecommerce_etl"]
    assert d.catchup is False and d.max_active_runs == 1 and d.default_args["retries"] == 2
    order = ["check_raw_data_availability", "extract_kafka_events", "validate_raw_data", "remove_duplicates", "archive_processed_events", "generate_reports", "validate_output_files"]
    assert sorted(t.task_id for t in d.tasks) == sorted(order)
    down = {t.task_id: t.downstream_task_ids for t in d.tasks}
    for a, b in zip(order, order[1:]): assert b in down[a], f"{a} must run before {b}"
