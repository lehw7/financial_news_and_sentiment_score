# dags/daily_finance_news_dag.py
"""
Airflow DAG: Run daily ETL for finance + news (2 days for lag)
Uploads 59-variable parquet (no market_direction)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys, os

# -----------------------------
# Ensure Airflow can import /etl
# -----------------------------
dag_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.abspath(os.path.join(dag_dir, ".."))
if project_root not in sys.path:
    sys.path.append(project_root)

# Now we can safely import run_daily_etl()
from etls.daily_etl import run_daily_etl

# -----------------------------
# Default args for DAG
# -----------------------------
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# -----------------------------
# DAG definition
# -----------------------------
with DAG(
    dag_id='daily_finance_news_dag',
    default_args=default_args,
    description='Daily ETL (finance + Polygon news) → upload parquet with lag features',
    schedule_interval='0 6 * * *',  # run every day at 06:00 UTC
    start_date=datetime(2025, 11, 1),
    catchup=False,
    tags=['finance', 'news', 'ETL'],
) as dag:

    def run_daily_etl_task(**context):
        # compute target date as "today UTC"
        today_str = datetime.utcnow().strftime("%Y-%m-%d")
        print(f"Running daily ETL for {today_str}")
        df = run_daily_etl(target_date=today_str)
        print("ETL done, rows:", len(df))
        return "OK"

    run_etl = PythonOperator(
        task_id='run_daily_finance_etl',
        python_callable=run_daily_etl_task,
        provide_context=True,
    )

    run_etl
