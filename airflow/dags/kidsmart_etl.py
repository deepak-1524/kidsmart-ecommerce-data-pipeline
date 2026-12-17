import os, re
from datetime import datetime, timedelta
from airflow.sdk import dag, task, get_current_context
from include.etl import incremental as inc

SCHEDULE = os.getenv("KIDSMART_SCHEDULE", "*/5 * * * *")   # or @hourly, @daily

@dag(dag_id="kidsmart_ecommerce_etl", schedule=SCHEDULE, start_date=datetime(2026, 12, 1), catchup=False,
     max_active_runs=1, default_args={"retries": 2, "retry_delay": timedelta(minutes=1)}, tags=["kidsmart"])
def kidsmart():
    @task.short_circuit
    def check_raw_data_availability(): return inc.has_new_data()
    @task
    def extract_kafka_events():
        return inc.extract(re.sub(r"\W", "_", get_current_context()["run_id"]))
    @task
    def validate_raw_data(path): return inc.validate(path)
    @task
    def remove_duplicates(path): return inc.dedupe(path)
    @task
    def archive_processed_events(path): return inc.commit(path)

    @task
    def generate_reports():
        from include.etl import reports
        return reports.generate()
    @task
    def validate_output_files():
        from include.etl import reports
        reports.check()

    extracted = extract_kafka_events()
    check_raw_data_availability() >> extracted
    archive_processed_events(remove_duplicates(validate_raw_data(extracted))) >> generate_reports() >> validate_output_files()
kidsmart()
