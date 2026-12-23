# Optional Superset (ticket 09): the official image plus the StarRocks SQLAlchemy dialect.
FROM apache/superset:6.1.0
USER root
# Superset's StarRocks engine spec also needs the MySQL client driver (mysqlclient).
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-libmysqlclient-dev build-essential pkg-config \
 && . /app/.venv/bin/activate && uv pip install --no-cache starrocks==1.3.5 mysqlclient==2.3.2 \
 && apt-get purge -y build-essential && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*
COPY superset/superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 superset/start.sh /app/start-demo.sh
USER superset
CMD ["/app/start-demo.sh"]
