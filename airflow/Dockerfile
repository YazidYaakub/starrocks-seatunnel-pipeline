FROM apache/airflow:3.4.1-python3.12

# The Batch logic lives in the pipeline_demo package; the DAG only schedules it.
COPY --chown=airflow:root pyproject.toml README.md* /opt/pipeline-demo/
COPY --chown=airflow:root src /opt/pipeline-demo/src
RUN pip install --no-cache-dir /opt/pipeline-demo
