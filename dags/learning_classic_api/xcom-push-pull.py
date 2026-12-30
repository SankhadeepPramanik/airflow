from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from airflow.operators.bash import BashOperator
from datetime import datetime

# ---------- Task 1: Extract (implicit XCom push with TWO values) ----------
def extract():
    # Implicit XCom push
    # key = "return_value"
    return "raw_data", 10


# ---------- Task 2: Transform (explicit XCom pull using **kwargs) ----------
def transform(**kwargs):
    ti = kwargs["ti"]

    # Pull tuple from extract_task
    data, count = ti.xcom_pull(task_ids="extract_task")

    transformed_data = data.upper()
    new_count = count * 2

    print(f"Transformed data: {transformed_data}, Count: {new_count}")

    # Implicit XCom push
    return transformed_data, new_count


# ---------- Task 3: Load (explicit XCom pull WITHOUT kwargs) ----------
def load():
    context = get_current_context()
    ti = context["ti"]

    # Pull tuple from transform_task
    data, count = ti.xcom_pull(task_ids="transform_task")

    print(f"Loading data: {data}")
    print(f"Final count: {count}")

    return "load_completed"


with DAG(
    dag_id="xcom_two_values_full_flow",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load,
    )

    show_xcom_task = BashOperator(
        task_id="show_xcom_task",
        bash_command="""
        echo "Extract XCom: {{ ti.xcom_pull(task_ids='extract_task') }}"
        echo "Transform XCom: {{ ti.xcom_pull(task_ids='transform_task') }}"
        """
    )

    extract_task >> transform_task >> load_task >> show_xcom_task
