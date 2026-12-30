from airflow.sdk import dag,task
from airflow.models import Variable
from datetime import datetime, timedelta

env=Variable.get("env")
# Default args
default_args = {
    "owner": "NextGen",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# ---------------- DAG ----------------
@dag(
    dag_id="taskflow_api_comprehensive_example",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    max_active_tasks=5,
    tags=["dremio", "DBT","ETL","Order"],

)
def taskflow_example():

    # ---------- Task 1: Generate multiple values (implicit XCom) ----------
    @task()
    def generate_metrics():
        record_count = 120
        status = "SUCCESS"
        info = {"user": "airflow", "env": env}
        # Implicit XCom push via return
        return {"record_count": record_count, "status": status, "info": info}

    # ---------- Task 2: Transform metrics ----------
    @task()
    def transform_metrics(metrics: dict):
        # Can modify data, push multiple things
        transformed = {
            "record_count": metrics["record_count"] * 2,
            "status": metrics["status"].lower(),
            "user_env": f"{metrics['info']['user']}_{metrics['info']['env']}"
        }
        return transformed  # implicit XCom push

    # ---------- Task 3a: Parallel Task 1 ----------
    @task()
    def save_to_db(transformed: dict):
        print(f"Saving to DB: {transformed}")
        return "db_saved"  # implicit XCom

    # ---------- Task 3b: Parallel Task 2 ----------
    @task()
    def send_to_api(transformed: dict):
        print(f"Sending to API: {transformed}")
        return "api_sent"

    # ---------- Task 4: Combine results from parallel tasks ----------
    @task()
    def aggregate_results(db_status: str, api_status: str):
        print(f"Aggregated results -> DB: {db_status}, API: {api_status}")
        return {"db": db_status, "api": api_status}

    # ---------- Task 5: Conditional branching ----------
    @task()
    def conditional_task(agg_results: dict):
        if agg_results["db"] == "db_saved":
            print("DB saved successfully -> do extra processing")
            return "extra_processing_done"
        else:
            print("Skip extra processing")
            return "skipped"

    # ---------------- Taskflow orchestration ----------------
    # Serial flow
    metrics = generate_metrics()
    transformed = transform_metrics(metrics)

    # Parallel tasks
    db_status = save_to_db(transformed)
    api_status = send_to_api(transformed)

    # Aggregate results (waits for parallel tasks)
    aggregated = aggregate_results(db_status, api_status)

    # Conditional processing
    conditional_task(aggregated)

# Instantiate DAG
taskflow_example()
