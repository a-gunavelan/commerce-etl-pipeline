# Airflow 3.4.0 supports Python 3.14 and PostgreSQL 16 for its metadata DB.
# Keep Airflow and provider dependency resolution under the official constraints.
FROM apache/airflow:3.4.0-python3.14

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.14

COPY requirements.txt /tmp/etl-requirements.txt
COPY airflow/requirements.txt /tmp/airflow-requirements.txt

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /tmp/airflow-requirements.txt \
    -r /tmp/etl-requirements.txt

ENV PYTHONPATH="/opt/etl/src"
ENV TZ="Asia/Kolkata"
