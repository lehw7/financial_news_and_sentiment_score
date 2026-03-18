# dags/finance_etl_dag.py
import sys
import logging
import io
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List
import pandas as pd
import time

sys.path.append("/opt/airflow/etls")
from airflow.decorators import dag, task
from azure_env import AZURE_STORAGE_CONNECTION_STRING, CONTAINER_RAW
from azure.storage.blob import BlobServiceClient

from finance_etl import fetch_finance_for_date

# optional: pip install holidays
try:
    import holidays
    US_HOLIDAYS = holidays.US(years=[2023, 2024, 2025])
except Exception:
    US_HOLIDAYS = None

log = logging.getLogger("airflow.task")
log.setLevel(logging.INFO)

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

START_DATE = datetime(2023, 1, 1)
END_DATE = datetime(2025, 10, 31)

DEFAULT_TICKERS = ["^GSPC", "SPY", "^VIX", "GC=F", "CL=F", "DX-Y.NYB", "UUP"]

blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)

def upload_finance_to_blob(rows: List[dict], date_str: str, retries: int = 3):
    if not rows:
        log.warning("No data to upload for %s", date_str)
        return
    out_buffer = io.BytesIO()
    df = pd.DataFrame(rows)
    # write json bytes
    df.to_json(out_buffer, orient="records", lines=True, force_ascii=False)
    out_buffer.seek(0)   # IMPORTANT: reset pointer
    blob_name = f"finance/date={date_str}/finance_{date_str}.json"

    for attempt in range(retries):
        try:
            blob_client = blob_service_client.get_blob_client(container=CONTAINER_RAW, blob=blob_name)
            blob_client.upload_blob(out_buffer.getvalue(), overwrite=True)
            log.info(f"Uploaded {len(rows)} records for {date_str} → blob://{CONTAINER_RAW}/{blob_name}")
            break
        except Exception as e:
            log.warning("Attempt %d upload failed for %s: %s", attempt+1, blob_name, e)
            time.sleep(5)
    else:
        log.error("All retries failed for upload to %s", blob_name)

def generate_trading_days(start: datetime, end: datetime):
    # business days (mon-fri)
    days = pd.bdate_range(start=start, end=end).to_pydatetime().tolist()
    if US_HOLIDAYS:
        days = [d for d in days if d.date() not in US_HOLIDAYS]
    return days

@dag(
    dag_id="finance_pipeline_azure",
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    start_date=datetime(2025, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=["finance", "azure", "etl", "bulk"],
)
def finance_pipeline_bulk():

    @task()
    def fetch_and_upload_financials(tickers: List[str] = DEFAULT_TICKERS):
        log.info("=== START fetch_and_upload_financials ===")
        dates = generate_trading_days(START_DATE, END_DATE)
        log.info("Total finance trading-days to fetch: %d", len(dates))
        uploaded_blobs = []

        def process_day(date_obj):
            date_str = date_obj.strftime("%Y-%m-%d")
            log.info(">>> Fetching finance data for %s", date_str)
            try:
                rows = fetch_finance_for_date(date_obj, tickers)
            except Exception as e:
                log.exception("fetch_finance_for_date failed for %s: %s", date_str, e)
                return None

            if not rows:
                log.warning("No rows returned for %s", date_str)
            else:
                log.info("Fetched %d rows for %s", len(rows), date_str)

            if rows:
                upload_finance_to_blob(rows, date_str)
                return f"finance/date={date_str}/finance_{date_str}.json"
            return None

        # Beware rate-limits: don't set too many threads
        with ThreadPoolExecutor(max_workers=3) as exe:
            futures = {exe.submit(process_day, d): d for d in dates}
            for future in as_completed(futures):
                blob_path = future.result()
                if blob_path:
                    uploaded_blobs.append(blob_path)

        log.info("=== FINISHED fetch_and_upload_financials, uploaded blobs: %d ===", len(uploaded_blobs))
        return uploaded_blobs

    fetch_and_upload_financials_task = fetch_and_upload_financials()

dag = finance_pipeline_bulk()
