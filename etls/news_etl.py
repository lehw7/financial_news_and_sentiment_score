# news_etl.py
import requests
import logging
import time
from datetime import datetime, timedelta
from typing import List, Dict
import io
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from news_env import MARKETAUX_API_KEY, NEWSDATA_API_KEY, POLYGON_API_KEY

# --- Azure Blob ---
from azure.storage.blob import BlobServiceClient
from azure_env import AZURE_STORAGE_CONNECTION_STRING, CONTAINER_RAW

# -----------------------------------
# Logger
# -----------------------------------
log = logging.getLogger("news_etl")
log.setLevel(logging.INFO)

# -----------------------------------
# Azure Blob Config
# -----------------------------------
blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)


# -----------------------------------
# Upload JSON per day
# -----------------------------------
def upload_json_blob(data: List[Dict], date_str: str, container_name: str = CONTAINER_RAW):
    if not data:
        log.warning(f"No data for {date_str}, skipping upload.")
        return

    out_buffer = io.BytesIO()
    pd.DataFrame(data).to_json(out_buffer, orient="records", lines=True, force_ascii=False)

    blob_name = f"news/date={date_str}/news_{date_str}.json"
    try:
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
        blob_client.upload_blob(out_buffer.getvalue(), overwrite=True)
        log.info(f"Uploaded {len(data)} articles for {date_str} → blob://{container_name}/{blob_name}")
    except Exception as e:
        log.exception(f"Failed to upload to blob://{container_name}/{blob_name}: {e}")


# -----------------------------------
# Safe Request Helper (exponential backoff)
# -----------------------------------
def safe_request(url, params=None, headers=None, max_retry=5, sleep_sec=5):
    for attempt in range(1, max_retry + 1):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=30)
            if r.status_code in [429, 500, 502, 503]:
                wait = sleep_sec * (2 ** (attempt - 1))
                log.warning("Request %s status %d. Retry %d/%d after %ds",
                            url, r.status_code, attempt, max_retry, wait)
                time.sleep(wait)
                continue
            r.raise_for_status()
            return r.json()
        except Exception as e:
            wait = sleep_sec * (2 ** (attempt - 1))
            log.warning("Request failed %s attempt %d/%d: %s. Retry after %ds", url, attempt, max_retry, e, wait)
            time.sleep(wait)
    return None


# -----------------------------------
# Crawl MarketAux (per day)
# -----------------------------------
def crawl_marketaux_single_day(date_str: str) -> List[Dict]:
    articles = []
    url = "https://api.marketaux.com/v1/news/all"
    headers = {"User-Agent": "Mozilla/5.0 (compatible; AirflowCrawler/1.0)"}
    page = 1
    while True:
        params = {
            "api_token": MARKETAUX_API_KEY,
            "language": "en",
            "published_after": f"{date_str}T00:00:00Z",
            "published_before": f"{date_str}T23:59:59Z",
            "page": page,
            "per_page": 100
        }
        data = safe_request(url, params=params, headers=headers)
        if data and "data" in data and data["data"]:
            for a in data["data"]:
                a["source"] = "MarketAux"
                a["published_date"] = a.get("published_at", "")[:10]
            articles.extend(data["data"])
            log.info(f"MarketAux {date_str} page {page}: fetched {len(data['data'])}")
            if len(data["data"]) < 100:
                break
            page += 1
        else:
            break
    return articles


# -----------------------------------
# Crawl NewsData.io (per day, tuần tự)
# -----------------------------------
def crawl_newsdata_single_day(date_str: str) -> List[Dict]:
    articles = []
    url = "https://newsdata.io/api/1/news"
    params = {
        "apikey": NEWSDATA_API_KEY,
        "q": "finance OR stock OR market",
        "from_date": date_str,
        "to_date": date_str,
        "language": "en",
    }
    data = safe_request(url, params=params)
    if data and "results" in data:
        for a in data["results"]:
            a["source"] = "NewsData"
            a["published_date"] = a.get("pubDate", "")[:10]
        log.info(f"NewsData {date_str}: fetched {len(data['results'])}")
        articles.extend(data["results"])
    return articles


# -----------------------------------
# Crawl Polygon.io (per day)
# -----------------------------------
def crawl_polygon_single_day(date_str: str) -> List[Dict]:
    articles = []
    url = "https://api.polygon.io/v2/reference/news"
    headers = {"Authorization": f"Bearer {POLYGON_API_KEY}"}
    params = {
        "published_utc.gte": f"{date_str}T00:00:00Z",
        "published_utc.lte": f"{date_str}T23:59:59Z",
        "limit": 50
    }
    data = safe_request(url, params=params, headers=headers)
    if data and "results" in data:
        for a in data["results"]:
            a["source"] = "Polygon"
            a["published_date"] = a.get("published_utc", "")[:10]
        log.info(f"Polygon {date_str}: fetched {len(data['results'])}")
        articles.extend(data["results"])
    return articles


# -----------------------------------
# Fetch all sources for a single day
# -----------------------------------
def fetch_single_day(date_str: str) -> List[Dict]:
    results = []
#-----------
    # # MarketAux & Polygon song song
    # with ThreadPoolExecutor(max_workers=2) as exe_sources:
    #     futures = {
    #         exe_sources.submit(crawl_marketaux_single_day, date_str): "MarketAux",
    #         exe_sources.submit(crawl_polygon_single_day, date_str): "Polygon",
    #     }
    #     for f in as_completed(futures):
    #         src = futures[f]
    #         try:
    #             data = f.result()
    #             results.extend(data)
    #             log.info(f"{src} {date_str}: fetched {len(data)} articles")
    #         except Exception as e:
    #             log.error(f"{src} {date_str} failed: {e}")
    #
    # # NewsData riêng, tuần tự (giảm rate limit)
    # try:
    #     data = crawl_newsdata_single_day(date_str)
    #     results.extend(data)
    #     log.info(f"NewsData {date_str}: fetched {len(data)} articles")
    # except Exception as e:
    #     log.error(f"NewsData {date_str} failed: {e}")

#--------------
    # Chỉ chạy Polygon
    try:
        data = crawl_polygon_single_day(date_str)
        results.extend(data)
        log.info(f"Polygon {date_str}: fetched {len(data)} articles")
    except Exception as e:
        log.error(f"Polygon {date_str} failed: {e}")
    # Upload per day
    if results:
        valid_articles = [a for a in results if a.get("published_date") and a["published_date"].startswith("20")]
        upload_json_blob(valid_articles, date_str)

    return results


# -----------------------------------
# Fetch historical range
# -----------------------------------
def fetch_news_historical(from_date: str, to_date: str):
    start_dt = datetime.strptime(from_date, "%Y-%m-%d")
    end_dt = datetime.strptime(to_date, "%Y-%m-%d")
    date_list = []
    curr = start_dt
    while curr <= end_dt:
        date_list.append(curr.strftime("%Y-%m-%d"))
        curr += timedelta(days=1)

    log.info(f"Fetching news from {from_date} to {to_date} ({len(date_list)} days)")

    # Parallel per day (max_workers = 5)
    with ThreadPoolExecutor(max_workers=min(len(date_list), 5)) as exe_day:
        future_to_date = {exe_day.submit(fetch_single_day, date_str): date_str for date_str in date_list}

        for future in as_completed(future_to_date):
            date_str = future_to_date[future]
            try:
                _ = future.result()
                log.info(f"{date_str}: fetch & upload completed")
            except Exception as e:
                log.error(f"{date_str}: fetch failed: {e}")
