FROM apache/airflow:2.9.0

USER root

RUN apt-get update && apt-get install -y \
    libpq-dev \
    gcc \
    && apt-get clean

USER airflow

COPY requirements-airflow.txt .

RUN pip install -r requirements-airflow.txt
