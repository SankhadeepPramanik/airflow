from airflow.sdk import dag, task 
from airflow.providers.standard.operators.bash import BashOperator
from datetime import *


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
    dag_id="practice_dag1",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    max_consecutive_failed_dag_runs=3,  # Pause after 3 failures
    default_args=default_args
)
def operators_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")
    
    @task.bash
    def bash_task_modern():
        return "echo https://airflow.apache.org/"

    bash_task_oldschool = BashOperator(
    task_id="bash_task_oldschool",
    bash_command="echo https://airflow.apache.og/",
    )

    
    
    # Defining task dependencies
    first = first_task()
    second = second_task()
    bash_modern = bash_task_modern()
    bash_oldschool = bash_task_oldschool   
    
    first >> second >> bash_modern >> bash_oldschool

# Instantiating the DAG
operators_dag()