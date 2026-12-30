from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator
from include.reused_func import load, fetch
from datetime import datetime

@dag(
    dag_id="reuse_functions_example",
    start_date=datetime(2026, 3, 8),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
)
def reuse_functions_example():

    @task
    def load_task1():
        return load(42)

    @task
    def fetch_task1(data):
        return fetch(data)

    @task
    def load_task2():
        return load(99)

    @task
    def fetch_task2(data):
        return fetch(data)

    # Load & Fetch
    data1 = load_task1()
    fetched1 = fetch_task1(data1)
    data2 = load_task2()
    fetched2 = fetch_task2(data2)

    # Merge task (runs after both fetch tasks)
    merge = EmptyOperator(task_id="merge_fetches")

    # Set dependencies
    [fetched1, fetched2] >> merge


reuse_functions_example()