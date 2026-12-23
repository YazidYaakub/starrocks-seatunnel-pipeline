FROM apache/airflow:3.4.1-python3.12

# dbt builds the Silver layer inside each Batch (ADR 0010). It installs cleanly
# into Airflow's own environment (checked: pip check reports no conflicts).
RUN pip install --no-cache-dir dbt-core==1.12.8 dbt-starrocks==1.12.3

# The Batch logic lives in the pipeline_demo package; the DAG only schedules it.
COPY --chown=airflow:root pyproject.toml README.md* /opt/pipeline-demo/
COPY --chown=airflow:root src /opt/pipeline-demo/src
RUN pip install --no-cache-dir /opt/pipeline-demo
COPY --chown=airflow:root dbt /opt/pipeline-demo/dbt
