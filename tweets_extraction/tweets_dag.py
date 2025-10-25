from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
#from airflow.utils.dates import days_ago
from helpers.extract_tweets import fetch_tweets


default_args = {
    'start_date': datetime(2025, 10, 25),
    'retries': 1,
    'retry_delay': timedelta(minutes=10),
    'owner': 'airflow'
}

dag = DAG(
    'tweets_extraction_dag',
    default_args = default_args,
    description = 'DAG to run tweets extraction using tweepy',
    schedule = '@daily'
)

run_extraction = PythonOperator(
    task_id = 'tweets_extraction_task',
    python_callable = fetch_tweets,
    dag = dag
)

run_extraction