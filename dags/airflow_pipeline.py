from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys, os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from scripts.job_store import get_jobs
from scripts.compute import estimate_compute
from scripts.scheduler import run_scheduler


def fetch_jobs(**context):
    execution_time = context['execution_date']
    jobs = get_jobs(execution_time)
    
    print(f"TOTAL JOBS FETCHED: {len(jobs)}")
    
    return jobs


def estimate(**context):
    jobs = context['ti'].xcom_pull(task_ids='fetch_jobs')

    for job in jobs:
        job["compute"] = estimate_compute(job)

    return jobs


def schedule(**context):
    jobs = context['ti'].xcom_pull(task_ids='estimate')
    state = run_scheduler(jobs)
    return state


def execute(**context):
    state = context['ti'].xcom_pull(task_ids='schedule')

    for job in state["running"]:
        print(f"🚀 EXECUTING {job['id']} ({job['compute']})")


with DAG(
    dag_id="real_queue_scheduler",
    start_date=datetime(2024, 1, 1),
    schedule=timedelta(minutes=1),
    catchup=False
) as dag:

    t1 = PythonOperator(task_id="fetch_jobs", python_callable=fetch_jobs)
    t2 = PythonOperator(task_id="estimate", python_callable=estimate)
    t3 = PythonOperator(task_id="schedule", python_callable=schedule)
    t4 = PythonOperator(task_id="execute", python_callable=execute)

    t1 >> t2 >> t3 >> t4