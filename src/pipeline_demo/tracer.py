"""Ticket 01 tracer bullet: one hand-started Batch from end to end.

Generate Orders in Elasticsearch, run one SeaTunnel job into StarRocks,
write a Recording, and check it.
"""

from __future__ import annotations

import json
import re
import subprocess
import time
from datetime import datetime
from pathlib import Path

from pipeline_demo import checker, generator, stores
from pipeline_demo.volume import Volume

SEATUNNEL_VERSION = "3.1.0"
STARROCKS_VERSION = "4.2.1"
ELASTICSEARCH_VERSION = "8.19.26"

READ_RE = re.compile(r"Total Read Count\s*:\s*(\d+)")
WRITE_RE = re.compile(r"Total Write Count\s*:\s*(\d+)")


def run_seatunnel_job(job: str) -> tuple[str, list[str], float, str]:
    """Runs a SeaTunnel job once in local mode. Returns (outcome, log lines, seconds, raw log)."""
    started = time.monotonic()
    proc = subprocess.run(
        ["docker", "compose", "--profile", "batch", "run", "--rm", "seatunnel",
         "--config", f"/jobs/{job}", "-m", "local"],
        cwd=stores.REPO_ROOT, capture_output=True, text=True,
    )
    elapsed = time.monotonic() - started
    log = proc.stdout + proc.stderr
    lines = log.splitlines()
    outcome = "succeeded" if proc.returncode == 0 else "failed"
    return outcome, lines, elapsed, log


def log_excerpt(lines: list[str], limit: int = 25) -> list[str]:
    keep = [l for l in lines if re.search(r"Job Statistic|Total|Start Time|End Time|Elapsed|Job .*(FINISHED|FAILED)|ERROR", l)]
    return (keep or lines)[-limit:]


def main(order_count: int = 200, out: Path | None = None) -> int:
    out = out or stores.REPO_ROOT / "out" / "tracer.json"
    started_at = datetime.now()

    print("waiting for Elasticsearch and StarRocks ...")
    stores.wait_until_ready()

    print(f"writing {order_count} Orders to Elasticsearch ...")
    tracer_volume = Volume(funds=10, history_days=7, orders=order_count, deposits=0,
                           investors=500, live_orders_per_second=0)
    with stores.elasticsearch() as es:
        generator.load_history(es, tracer_volume)

    print("preparing StarRocks ...")
    stores.apply_starrocks_schema()
    stores.truncate_starrocks_orders()

    print("running one SeaTunnel Batch ...")
    batch_started = datetime.now()
    outcome, lines, seconds, raw = run_seatunnel_job("orders-tracer.conf")
    read = READ_RE.findall(raw)
    written = WRITE_RE.findall(raw)

    es_orders = stores.es_count("orders")
    sr_orders, sr_duplicates = stores.starrocks_counts("orders", "order_id")

    recording = {
        "schema_version": checker.SCHEMA_VERSION,
        "kind": "tracer",
        "started_at": started_at.isoformat(timespec="seconds"),
        "finished_at": datetime.now().isoformat(timespec="seconds"),
        "versions": {
            "seatunnel": SEATUNNEL_VERSION,
            "starrocks": STARROCKS_VERSION,
            "elasticsearch": ELASTICSEARCH_VERSION,
        },
        "volume": {"orders": order_count, "note": "test volume, not for publishing"},
        "batches": [{
            "number": 1,
            "started_at": batch_started.isoformat(timespec="seconds"),
            "duration_s": round(seconds, 2),
            "documents_read": int(read[-1]) if read else None,
            "documents_written": int(written[-1]) if written else None,
            "outcome": outcome,
            "log_excerpt": log_excerpt(lines),
        }],
        "counts": {"orders": {"elasticsearch": es_orders, "starrocks": sr_orders}},
        "duplicates": {"orders": {"starrocks": sr_duplicates}},
    }
    failures = checker.check(recording)
    recording["check"] = {"passed": not failures, "failures": failures}

    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(recording, indent=2) + "\n")
    print(f"Recording written to {out}")
    if outcome == "failed":
        print("\n".join(lines[-40:]))
    print("PASS" if not failures else "FAIL\n  - " + "\n  - ".join(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
