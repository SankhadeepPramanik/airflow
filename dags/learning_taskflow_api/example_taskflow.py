from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default args
default_args = {
    'owner': 'NextGen',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['asd@gmail.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=2)
}

# ---------- DAG using @dag decorator ----------
@dag(
    dag_id="xcom_taskflow_full_example",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args=default_args
)
def xcom_taskflow_dag():

    # ---------- Task 1: Generate metrics ----------
    @task()
    def generate_metrics():
        record_count = 120
        status = "SUCCESS"
        # Returning a dict automatically pushes to XCom
        return {"record_count": record_count, "status": status}

    # ---------- Task 2: Consume metrics ----------
    @task()
    def consume_metrics(metrics: dict):
        record_count = metrics["record_count"]
        status = metrics["status"]
        print(f"[TaskFlow] count={record_count}, status={status}")
        # Optional return
        return "consumed_metrics"

    # ---------- Instantiate tasks ----------
    metrics = generate_metrics()
    consume_metrics(metrics)

# ---------- Instantiate DAG ----------
dag = xcom_taskflow_dag()
