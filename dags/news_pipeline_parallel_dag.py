from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../etls'))

from news_etl import fetch_single_day

log = logging.getLogger("news_pipeline")
log.setLevel(logging.INFO)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['alerts@yourdomain.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='news_pipeline_historical',
    default_args=default_args,
    description='Fetch historical finance news (MarketAux, NewsData, Polygon) and upload to Azure Blob',
    schedule_interval=None,  # manual trigger
    start_date=datetime(2025, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=['news', 'finance', 'azure'],
) as dag:

    def fetch_news_historical(from_date: str, to_date: str, batch_size: int = 7):
        """Fetch news for a range of dates in batches, parallel per day."""
        start_dt = datetime.strptime(from_date, "%Y-%m-%d")
        end_dt = datetime.strptime(to_date, "%Y-%m-%d")
        all_dates = []
        curr = start_dt
        while curr <= end_dt:
            all_dates.append(curr.strftime("%Y-%m-%d"))
            curr += timedelta(days=1)

        log.info(f"Total dates to fetch: {len(all_dates)}")

        # Process in batches
        for i in range(0, len(all_dates), batch_size):
            batch = all_dates[i:i + batch_size]
            log.info(f"Processing batch {i // batch_size + 1}: {batch}")

            with ThreadPoolExecutor(max_workers=min(len(batch), 5)) as exe_day:
                future_to_date = {exe_day.submit(fetch_single_day, date_str): date_str for date_str in batch}
                for future in as_completed(future_to_date):
                    date_str = future_to_date[future]
                    try:
                        _ = future.result()
                        log.info(f"{date_str}: fetch & upload completed")
                    except Exception as e:
                        log.error(f"{date_str}: fetch failed: {e}")

    fetch_historical_task = PythonOperator(
        task_id='fetch_news_historical',
        python_callable=fetch_news_historical,
        op_kwargs={
            'from_date': '2023-01-01',
            'to_date': '2024-12-31',
            'batch_size': 7  # mỗi batch 7 ngày để tránh rate limit
        },
        execution_timeout=timedelta(hours=6)
    )

    fetch_historical_task