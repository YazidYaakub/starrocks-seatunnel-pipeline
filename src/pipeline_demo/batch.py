"""One Batch of the Modern pipeline (ADRs 0003, 0005, 0007).

Reads every document whose last-updated time falls in
[previous succeeded Cutoff - Overlap window, new Cutoff) from Elasticsearch and
writes it into StarRocks through a SeaTunnel job submitted to the running
SeaTunnel server. The Cutoff only advances when the Batch succeeds.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

import httpx
import pymysql

from pipeline_demo.generator import ES_TIMESTAMP_FORMAT, INDICES, MAPPINGS, TIMESTAMP_FORMAT, utcnow

OVERLAP = timedelta(seconds=int(os.environ.get("OVERLAP_SECONDS", "120")))
EPOCH = datetime(1970, 1, 1)
FINAL_STATES = {"FINISHED", "FAILED", "CANCELED", "CANCELLED", "UNKNOWABLE"}

SEATUNNEL_URL = os.environ.get("SEATUNNEL_URL", "http://starrocks:8090")
ES_URL_FOR_SEATUNNEL = os.environ.get("ES_URL_FOR_SEATUNNEL", "http://elasticsearch:9200")
# The SeaTunnel server shares StarRocks' network namespace (see compose.yaml).
STARROCKS_FROM_SEATUNNEL = "127.0.0.1"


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


def job_config(window_start: datetime, cutoff: datetime, number: int) -> dict:
    """SeaTunnel job (JSON form) copying every index's documents in the window."""
    time_range = {"range": {"updated_at": {
        "gte": fmt(window_start), "lt": fmt(cutoff), "format": ES_TIMESTAMP_FORMAT}}}
    return {
        "env": {"job.mode": "BATCH", "parallelism": 1, "job.name": f"batch-{number}"},
        "source": [{
            "plugin_name": "Elasticsearch",
            "hosts": [ES_URL_FOR_SEATUNNEL],
            "index_list": [
                {"index": index, "query": time_range, "source": list(MAPPINGS[index])}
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
            "database": "platform",
            "enable_upsert_delete": True,
            "batch_max_rows": 50000,
            "batch_max_bytes": 67108864,
            "starrocks.config": {"format": "JSON", "strip_outer_array": True},
        }],
    }


def submit_and_wait(cfg: dict, timeout_s: int = 1800) -> tuple[str, str, dict]:
    """Returns (job id, final state, metrics)."""
    with httpx.Client(base_url=SEATUNNEL_URL, timeout=60) as st:
        resp = st.post("/submit-job", params={"format": "json"}, json=cfg)
        resp.raise_for_status()
        job_id = str(resp.json()["jobId"])
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            info = st.get(f"/running-job/{job_id}")
            body = info.json() if info.status_code == 200 and info.content else {}
            state = (body or {}).get("jobStatus")
            if not state or state in FINAL_STATES:
                finished = st.get("/finished-jobs").json()
                match = next((j for j in finished if str(j.get("jobId")) == job_id), None)
                if match:
                    return job_id, match["jobStatus"], match.get("metrics") or {}
                if state in FINAL_STATES:
                    return job_id, state, body.get("metrics") or {}
            time.sleep(2)
    return job_id, "TIMEOUT", {}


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
        note = ""
        try:
            job_id, state, metrics = submit_and_wait(job_config(window_start, cutoff, number))
        except Exception as exc:  # submission or polling failed: the Batch failed
            job_id, state, metrics, note = None, "FAILED", {}, f"{type(exc).__name__}: {exc}"[:1000]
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
