from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from airflow.operators.bash import BashOperator
from datetime import datetime,timedelta

# ---------- Task 1: Push TWO values via XCom (explicit) ----------
def generate_metrics(**kwargs):
    ti = kwargs["ti"]

    record_count = 120
    status = "SUCCESS"

    ti.xcom_push(key="record_count", value=record_count)
    ti.xcom_push(key="status", value=status)

    return "metrics_generated"


# ---------- Task 2: Pull using **kwargs ----------
def consume_with_kwargs(**kwargs):
    ti = kwargs["ti"]

    record_count = ti.xcom_pull(
        task_ids="generate_metrics_task",
        key="record_count",
    )
    status = ti.xcom_pull(
        task_ids="generate_metrics_task",
        key="status",
    )

    print(f"[kwargs] count={record_count}, status={status}")

    return "consumed_with_kwargs"


# ---------- Task 3: Pull WITHOUT kwargs (get_current_context) ----------
def consume_without_kwargs():
    context = get_current_context()
    ti = context["ti"]

    record_count = ti.xcom_pull(
        task_ids="generate_metrics_task",
        key="record_count",
    )
    status = ti.xcom_pull(
        task_ids="generate_metrics_task",
        key="status",
    )

    print(f"[context] count={record_count}, status={status}")

    return "consumed_without_kwargs"

default_args = {
    'owner': 'NextGen',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['asd@gmail.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=2)
    }
with DAG(
    dag_id="xcom_pull_with_and_without_kwargs",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,   # replaces 'concurrency'
    default_args=default_args
) as dag:

    generate_metrics_task = PythonOperator(
        task_id="generate_metrics_task",
        python_callable=generate_metrics,
    )

    consume_kwargs_task = PythonOperator(
        task_id="consume_with_kwargs_task",
        python_callable=consume_with_kwargs,
    )

    consume_context_task = PythonOperator(
        task_id="consume_without_kwargs_task",
        python_callable=consume_without_kwargs,
    )

    show_xcom_task = BashOperator(
        task_id="show_xcom_task",
        bash_command="""
        echo "Record count: {{ ti.xcom_pull(task_ids='generate_metrics_task', key='record_count') }}"
        echo "Status: {{ ti.xcom_pull(task_ids='generate_metrics_task', key='status') }}"
        """
    )

    generate_metrics_task >> consume_kwargs_task >> consume_context_task >> show_xcom_task
