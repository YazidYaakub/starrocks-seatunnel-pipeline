"""One Batch of the Modern pipeline (ADRs 0003, 0005, 0007).

Reads every document whose last-updated time falls in
[previous succeeded Cutoff - Overlap window, new Cutoff) from Elasticsearch and
writes it unchanged into the Bronze layer through a SeaTunnel job submitted to
the running SeaTunnel server, then builds the Silver layer for the same window
with dbt (ADR 0010). The Cutoff only advances when every step succeeds.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

import httpx
import pymysql

from pipeline_demo.generator import ES_TIMESTAMP_FORMAT, INDICES, MAPPINGS, NESTED, TIMESTAMP_FORMAT, utcnow

OVERLAP = timedelta(seconds=int(os.environ.get("OVERLAP_SECONDS", "120")))
EPOCH = datetime(1970, 1, 1)
FINAL_STATES = {"FINISHED", "FAILED", "CANCELED", "CANCELLED", "UNKNOWABLE"}

# Airflow sets SEATUNNEL_URL to http://starrocks:8090; on the host the port is published locally.
SEATUNNEL_URL = os.environ.get("SEATUNNEL_URL", "http://127.0.0.1:8090")
ES_URL_FOR_SEATUNNEL = os.environ.get("ES_URL_FOR_SEATUNNEL", "http://elasticsearch:9200")
# The SeaTunnel server shares StarRocks' network namespace (see compose.yaml).
STARROCKS_FROM_SEATUNNEL = "127.0.0.1"
DBT_DIR = os.environ.get("DBT_DIR", "/opt/pipeline-demo/dbt")


@dataclass
class BatchResult:
    number: int
    window_start: datetime
    cutoff: datetime
    outcome: str
    documents_read: int | None
    documents_written: int | None
    job_id: str | None
    note: str


def starrocks_conn():
    return pymysql.connect(
        host=os.environ.get("STARROCKS_HOST", "starrocks"),
        port=int(os.environ.get("STARROCKS_PORT", "9030")),
        user="root", password="", autocommit=True,
    )


def fmt(ts: datetime) -> str:
    return ts.strftime(TIMESTAMP_FORMAT)


def window(conn) -> tuple[int, datetime]:
    """Next Batch number and its window start."""
    with conn.cursor() as cur:
        cur.execute("SELECT COALESCE(MAX(batch_number), 0) FROM pipeline.batches")
        last_number = int(cur.fetchone()[0])
        cur.execute("SELECT MAX(cutoff) FROM pipeline.batches WHERE outcome = 'succeeded'")
        last_cutoff = cur.fetchone()[0]
    start = EPOCH if last_cutoff is None else last_cutoff - OVERLAP
    return last_number + 1, start


def bronze_fields(index: str) -> dict:
    """SeaTunnel field types for one index. Nested objects and arrays are declared
    as strings, which makes SeaTunnel pass them through as their JSON text; dates
    stay text too and StarRocks parses them on load."""
    types = {"double": "double"}
    return {field: "string" if field in NESTED[index] else types.get(spec.get("type"), "string")
            for field, spec in MAPPINGS[index].items()}


def job_config(window_start: datetime, cutoff: datetime, number: int) -> dict:
    """SeaTunnel job (JSON form) copying every index's documents in the window
    into the Bronze layer, unchanged."""
    time_range = {"range": {"updated_at": {
        "gte": fmt(window_start), "lt": fmt(cutoff), "format": ES_TIMESTAMP_FORMAT}}}
    return {
        "env": {"job.mode": "BATCH", "parallelism": 1, "job.name": f"batch-{number}"},
        "source": [{
            "plugin_name": "Elasticsearch",
            "hosts": [ES_URL_FOR_SEATUNNEL],
            "index_list": [
                {"index": index, "query": time_range,
                 "schema": {"table": index, "fields": bronze_fields(index)}}
                for index in INDICES
            ],
            "scroll_size": 5000,
        }],
        "sink": [{
            "plugin_name": "StarRocks",
            "nodeUrls": [f"{STARROCKS_FROM_SEATUNNEL}:8030"],
            "base-url": f"jdbc:mysql://{STARROCKS_FROM_SEATUNNEL}:9030/",
            "username": "root",
            "password": "",
            "database": "bronze",
            "table": "${table_name}",
            "enable_upsert_delete": True,
            "batch_max_rows": 50000,
            "batch_max_bytes": 67108864,
            "starrocks.config": {"format": "JSON", "strip_outer_array": True},
        }],
    }


def submit(cfg: dict) -> str:
    with httpx.Client(base_url=SEATUNNEL_URL, timeout=60) as st:
        resp = st.post("/submit-job", params={"format": "json"}, json=cfg)
        resp.raise_for_status()
        return str(resp.json()["jobId"])


def stop_job(job_id: str) -> None:
    """Stops a running SeaTunnel job without a savepoint (used by the Failure drill)."""
    with httpx.Client(base_url=SEATUNNEL_URL, timeout=60) as st:
        st.post("/stop-job", json={"jobId": int(job_id), "isStopWithSavePoint": False}).raise_for_status()


def job_metrics(job_id: str) -> dict:
    with httpx.Client(base_url=SEATUNNEL_URL, timeout=10) as st:
        info = st.get(f"/running-job/{job_id}")
        body = info.json() if info.status_code == 200 and info.content else {}
    return {"state": (body or {}).get("jobStatus"), **((body or {}).get("metrics") or {})}


def wait(job_id: str, timeout_s: int = 1800) -> tuple[str, dict]:
    """Returns (final state, metrics)."""
    with httpx.Client(base_url=SEATUNNEL_URL, timeout=60) as st:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            info = st.get(f"/running-job/{job_id}")
            body = info.json() if info.status_code == 200 and info.content else {}
            state = (body or {}).get("jobStatus")
            if not state or state in FINAL_STATES:
                finished = st.get("/finished-jobs").json()
                match = next((j for j in finished if str(j.get("jobId")) == job_id), None)
                if match:
                    return match["jobStatus"], match.get("metrics") or {}
                if state in FINAL_STATES:
                    return state, body.get("metrics") or {}
            time.sleep(1)
    return "TIMEOUT", {}


def build_silver(window_start: datetime, cutoff: datetime) -> str | None:
    """Runs dbt for the Silver layer over the Batch's window. Returns None on
    success, else the end of dbt's output."""
    window = json.dumps({"window_start": fmt(window_start), "cutoff": fmt(cutoff)})
    proc = subprocess.run(
        ["dbt", "run", "--select", "silver", "--vars", window,
         "--project-dir", DBT_DIR, "--profiles-dir", DBT_DIR],
        capture_output=True, text=True, timeout=1800)
    return None if proc.returncode == 0 else "dbt: " + (proc.stdout + proc.stderr)[-900:]


def as_int(value) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def run_batch(cutoff: datetime | None = None) -> BatchResult:
    cutoff = cutoff or utcnow()
    with starrocks_conn() as conn:
        number, window_start = window(conn)
        started = utcnow()
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO pipeline.batches (batch_number, window_start, cutoff, started_at, outcome) "
                "VALUES (%s, %s, %s, %s, 'running')", (number, window_start, cutoff, started))
        note, job_id = "", None
        try:
            job_id = submit(job_config(window_start, cutoff, number))
            with conn.cursor() as cur:  # visible while running, so the Failure drill can find it
                cur.execute("UPDATE pipeline.batches SET seatunnel_job_id = %s WHERE batch_number = %s",
                            (job_id, number))
            state, metrics = wait(job_id)
        except Exception as exc:  # submission or polling failed: the Batch failed
            state, metrics, note = "FAILED", {}, f"{type(exc).__name__}: {exc}"[:1000]
        if state == "FINISHED":
            try:
                note = build_silver(window_start, cutoff) or ""
            except Exception as exc:
                note = f"dbt: {type(exc).__name__}: {exc}"[:1000]
            if note:
                state = "SILVER_FAILED"
        outcome = "succeeded" if state == "FINISHED" else "failed"
        read, written = as_int(metrics.get("SourceReceivedCount")), as_int(metrics.get("SinkWriteCount"))
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO pipeline.batches VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (number, window_start, cutoff, started, utcnow(), outcome, read, written, job_id,
                 note or f"SeaTunnel job {state}"))
    result = BatchResult(number, window_start, cutoff, outcome, read, written, job_id, note)
    if outcome != "succeeded":
        raise RuntimeError(f"Batch {number} failed: {note or state}")
    return result
