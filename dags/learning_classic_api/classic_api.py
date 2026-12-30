from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import get_current_context 
from datetime import datetime, timedelta



# ---------- 1️⃣ Implicit XCom push ----------
def extract():
    return "raw_data"


# ---------- 2️⃣ get_current_context + implicit push ----------
def transform():
    context = get_current_context()
    ti = context["ti"]

    data = ti.xcom_pull(task_ids="extract_task")
    transformed = data.upper()

    return transformed


# ---------- 3️⃣ **kwargs + explicit XCom push ----------
def enrich(**kwargs):
    ti = kwargs["ti"]

    data = ti.xcom_pull(task_ids="transform_task")
    enriched = f"{data}_ENRICHED"

    # explicit push
    ti.xcom_push(key="enriched_data", value=enriched)

    return "enrich_completed"


# ---------- 4️⃣ **kwargs + explicit XCom pull ----------
def validate(**kwargs):
    ti = kwargs["ti"]

    enriched = ti.xcom_pull(
        task_ids="enrich_task",
        key="enriched_data"
    )

    print(f"Validated data: {enriched}")

    return "validation_done"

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
    dag_id="classic_api",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,   # replaces 'concurrency'
    default_args=default_args
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform,
    )

    enrich_task = PythonOperator(
        task_id="enrich_task",
        python_callable=enrich,
    )

    validate_task = PythonOperator(
        task_id="validate_task",
        python_callable=validate,
    )

    load_task = BashOperator(
        task_id="load_task",
        bash_command="""
        echo "Transform return: {{ ti.xcom_pull(task_ids='transform_task') }}"
        echo "Enriched explicit: {{ ti.xcom_pull(task_ids='enrich_task', key='enriched_data') }}"
        """
    )

    extract_task >> transform_task >> enrich_task >> validate_task >> load_task
