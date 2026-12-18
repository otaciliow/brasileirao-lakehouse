FROM apache/airflow:3.4.1-python3.12

USER airflow

RUN pip install --no-cache-dir \
    astronomer-cosmos==1.16.0 \
    dbt-core==1.12.8 \
    dbt-postgres==1.11.0 \
    requests==2.34.2 \
    s3fs==2026.9.0 \
    python-dotenv==1.2.4 \
    apache-airflow-providers-docker