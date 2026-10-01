# Airflow 3.2.2 (Python 3.12). Airflow itself is never pip-upgraded here: the
# project and dbt each get their own virtualenv, so their dependencies can't
# break Airflow's pinned ones (the usual cause of "works on my machine").
FROM apache/airflow:3.2.2-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends git \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow

# dbt in an isolated venv -> /opt/airflow/dbt-venv/bin/dbt
RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-databricks==1.12.5"

# Pipeline package in an isolated venv -> /opt/airflow/pipeline-venv/bin/rtv-pipeline
COPY --chown=airflow:root pyproject.toml README.md /opt/airflow/project/
COPY --chown=airflow:root src/rtv_pipeline /opt/airflow/project/src/rtv_pipeline
RUN python -m venv /opt/airflow/pipeline-venv \
 && /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir /opt/airflow/project

ENV RTV_DBT_BIN=/opt/airflow/dbt-venv/bin/dbt \
    RTV_PIPELINE_BIN=/opt/airflow/pipeline-venv/bin/rtv-pipeline
