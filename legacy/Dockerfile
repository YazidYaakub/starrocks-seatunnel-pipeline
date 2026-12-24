# The Legacy pipeline: plain Python on a schedule, no orchestrator.
FROM python:3.12-slim
WORKDIR /opt/pipeline-demo
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir .
ENTRYPOINT ["python", "-u", "-m", "pipeline_demo.legacy"]
