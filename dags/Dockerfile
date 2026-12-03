FROM apache/airflow:3.4.0

USER root

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags

WORKDIR /app

# Install ML forecasting, Iceberg, ClickHouse, and DockerOperator dependencies
USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow-providers-docker>=4.0.0,<5.0.0" \
    "pydantic>=2.9.0,<3.0.0" \
    "pydantic-settings>=2.5.0,<3.0.0" \
    "httpx>=0.27.2,<1.0.0" \
    "lightgbm>=4.5.0,<5.0.0" \
    "shap>=0.46.0,<1.0.0" \
    "pyiceberg[s3fs,pyarrow,pyiceberg-core]>=0.8.0,<1.0.0" \
    "pandas>=2.2.0,<3.0.0" \
    "numpy>=1.26.0,<3.0.0" \
    "scipy>=1.14.0,<2.0.0" \
    "scikit-learn>=1.5.0,<2.0.0" \
    "joblib>=1.4.0,<2.0.0" \
    "clickhouse-connect>=0.8.0,<1.0.0"

USER root

COPY shared/ /app/shared/
COPY forecasting/ /app/forecasting/
COPY dags/ /opt/airflow/dags/

RUN mkdir -p /app/models \
    && chown -R airflow:root /app /opt/airflow/dags

USER airflow
