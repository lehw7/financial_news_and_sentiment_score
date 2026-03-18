# etls/azure_etl.py
import io
import json
import logging
import pandas as pd
from azure.storage.blob import BlobServiceClient
from azure_env import AZURE_STORAGE_CONNECTION_STRING, CONTAINER_RAW

log = logging.getLogger("airflow.task")
log.setLevel(logging.INFO)

# Kết nối Azure Blob Storage
blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)


def upload_json_to_blob(obj, container_name: str = CONTAINER_RAW, blob_name: str = None) -> bool:
    """
    Upload Python object (list/dict) as JSON to Azure Blob Storage
    :param obj: Python dict/list
    :param container_name: Azure container name
    :param blob_name: path/blob name in container
    :return: True if upload successful
    """
    if not obj:
        log.warning("Empty object, nothing to upload.")
        return False

    # Nếu blob_name chưa truyền, tạo default
    if blob_name is None:
        log.error("Blob name must be provided")
        return False

    try:
        # Chuyển list/dict thành JSON lines
        out_buffer = io.BytesIO()
        if isinstance(obj, pd.DataFrame):
            df = obj
        else:
            df = pd.DataFrame(obj)
        df.to_json(out_buffer, orient="records", lines=True, force_ascii=False)

        # Upload lên blob
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
        blob_client.upload_blob(out_buffer.getvalue(), overwrite=True)

        log.info("Uploaded %d records → blob://%s/%s", len(obj), container_name, blob_name)
        return True
    except Exception as e:
        log.exception("Failed to upload to blob://%s/%s : %s", container_name, blob_name, e)
        return False