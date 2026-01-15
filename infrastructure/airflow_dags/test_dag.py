from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'test',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    'simple_test_dag',
    default_args=default_args,
    description='Simple test DAG',
    schedule_interval=None,
    catchup=False,
    tags=['test'],
)

def task_1(**context):
    print("Task 1: Hello from Airflow!")
    print(f"Execution date: {context['ds']}")
    return "task_1_complete"

def task_2(**context):
    result = context['ti'].xcom_pull(task_ids='test_task_1')
    print(f"Task 2: Received from task 1: {result}")
    print("Task 2: Processing complete!")
    return "task_2_complete"

def task_3(**context):
    result = context['ti'].xcom_pull(task_ids='test_task_2')
    print(f"Task 3: Received from task 2: {result}")
    print("Task 3: Final task complete!")

test_task_1 = PythonOperator(
    task_id='test_task_1',
    python_callable=task_1,
    dag=dag,
)

test_task_2 = PythonOperator(
    task_id='test_task_2',
    python_callable=task_2,
    dag=dag,
)

test_task_3 = PythonOperator(
    task_id='test_task_3',
    python_callable=task_3,
    dag=dag,
)

test_task_1 >> test_task_2 >> test_task_3