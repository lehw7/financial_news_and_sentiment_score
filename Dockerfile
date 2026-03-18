FROM apache/airflow:2.7.1-python3.11

# Chuyển sang root để có quyền cài gói
USER root

# Copy file yêu cầu Python
COPY requirements.txt /tmp/requirements.txt

# Cài package cơ bản từ requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# (Tùy chọn) Cài thêm PyTorch và Transformers cho sentiment model FinBERT
RUN pip install torch torchvision torchaudio --index-url https://download.pytorch.org/whl/cpu
RUN pip install transformers

# Copy code DAG và ETL vào container
COPY dags/ /opt/airflow/dags/
COPY etl/ /opt/airflow/etl/

# Quay lại user airflow (bảo mật)
USER airflow
