"""Tickets 03 and 04: load the platform history, let Airflow run scheduled
incremental Batches while live Orders arrive and change status, then write a
Recording and check it.

    uv run python -m pipeline_demo.incremental --volume test --live-seconds 300
"""

from __future__ import annotations

import argparse
import json
import subprocess
import threading
import time
from datetime import datetime

from pipeline_demo import batch, checker, generator, stores
from pipeline_demo.volume import VOLUMES

VERSIONS = {"seatunnel": "3.1.0", "starrocks": "4.2.1", "elasticsearch": "8.19.26", "airflow": "3.4.1"}
DAG = "seatunnel_batches"
TABLE_KEYS = {"orders": "order_id", "deposits": "deposit_id", "fund_prices": "price_id"}


def airflow(*args: str) -> None:
    subprocess.run(["docker", "compose", "exec", "-T", "airflow", "airflow", *args],
                   cwd=stores.REPO_ROOT, check=True, capture_output=True, text=True)


def wait_for_batch(after: datetime | None, timeout_s: int) -> dict:
    """Waits for a succeeded Batch whose Cutoff is later than `after` (any, if None)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        done = [b for b in stores.batches() if b["outcome"] == "succeeded"]
        if after is None and done:
            return done[0]  # the first Batch, not whichever finished most recently
        for b in reversed(done):
            if after is not None and b["cutoff"] > after:
                return b
        time.sleep(5)
    raise TimeoutError(f"no succeeded Batch with Cutoff after {after} within {timeout_s}s")


def iso(v):
    return v.isoformat(sep=" ") if isinstance(v, datetime) else v


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--volume", choices=VOLUMES, default="test")
    ap.add_argument("--live-seconds", type=int, default=300)
    ap.add_argument("--out", default=None)
    ap.add_argument("--skip-history", action="store_true", help="reuse data already loaded")
    args = ap.parse_args()
    volume = VOLUMES[args.volume]
    out = stores.REPO_ROOT / "out" / (args.out or f"incremental-{args.volume}.json")
    started_at = generator.utcnow()

    print("waiting for the stack ...")
    stores.wait_until_ready()
    airflow("dags", "pause", DAG)

    timings = {}
    if not args.skip_history:
        print(f"loading {args.volume} history into Elasticsearch ...")
        t = time.monotonic()
        with stores.elasticsearch() as es:
            loaded = generator.load_history(es, volume)
        timings["history_load_s"] = round(time.monotonic() - t, 1)
        print(f"  {loaded} in {timings['history_load_s']}s")
        stores.apply_starrocks_schema()
        stores.truncate_starrocks(("platform.orders", "platform.deposits", "platform.fund_prices",
                                   "pipeline.batches"))

    print("unpausing the Batch DAG; the first Batch copies the whole history ...")
    t = time.monotonic()
    airflow("dags", "unpause", DAG)
    first = wait_for_batch(None, timeout_s=3600)
    timings["first_batch_s"] = round(time.monotonic() - t, 1)
    print(f"  first Batch done: {first['documents_written']} documents")

    samples: list[dict] = []
    stop_sampling = threading.Event()

    live_start = generator.utcnow()

    def sample():
        # Only measure once a live Order has reached StarRocks; before that the
        # newest row is from the history load and says nothing about the pipeline.
        while not stop_sampling.is_set():
            now = generator.utcnow()
            age = stores.freshness_seconds(now)
            if age is not None and age <= (now - live_start).total_seconds():
                samples.append({"at": iso(now), "freshness_s": age})
            stop_sampling.wait(10)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    print(f"live Orders for {args.live_seconds}s ...")
    with stores.elasticsearch() as es:
        live = generator.run_live(es, volume, args.live_seconds)
    live_end = generator.utcnow()
    print(f"  {live}")

    print("waiting for a Batch whose Cutoff is after the last live write ...")
    wait_for_batch(live_end, timeout_s=600)
    stop_sampling.set()
    sampler.join()
    airflow("dags", "pause", DAG)
    deadline = time.monotonic() + 600
    while any(b["outcome"] == "running" for b in stores.batches()) and time.monotonic() < deadline:
        time.sleep(5)  # let a Batch already in progress finish before recording

    counts, duplicates = {}, {}
    for table, key in TABLE_KEYS.items():
        rows, dups = stores.starrocks_counts(table, key)
        counts[table] = {"elasticsearch": stores.es_count(table), "starrocks": rows}
        duplicates[table] = {"starrocks": dups}

    batches = []
    for b in stores.batches():
        duration = (b["finished_at"] - b["started_at"]).total_seconds() if b["finished_at"] else None
        batches.append({
            "number": b["batch_number"], "window_start": iso(b["window_start"]), "cutoff": iso(b["cutoff"]),
            "started_at": iso(b["started_at"]), "duration_s": duration, "outcome": b["outcome"],
            "documents_read": b["documents_read"], "documents_written": b["documents_written"],
            "seatunnel_job_id": b["seatunnel_job_id"], "note": b["note"],
        })

    recording = {
        "schema_version": checker.SCHEMA_VERSION,
        "kind": "run",
        "published": args.volume == "published",
        "started_at": iso(started_at),
        "finished_at": iso(generator.utcnow()),
        "versions": VERSIONS,
        "machine": "Azure Standard_D4as_v4 (4 vCPU, 16 GB), East Asia",
        "volume": volume.as_dict(),
        "overlap_s": int(batch.OVERLAP.total_seconds()),
        "timings": timings,
        "live": live,
        "batches": batches,
        "freshness": samples,
        "counts": counts,
        "duplicates": duplicates,
        "order_status_counts": {"elasticsearch": stores.es_status_counts(),
                                "starrocks": stores.starrocks_status_counts()},
    }
    failures = checker.check(recording)
    recording["check"] = {"passed": not failures, "failures": failures}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(recording, indent=2, default=str) + "\n")
    print(f"Recording written to {out}")
    print("PASS" if not failures else "FAIL\n  - " + "\n  - ".join(failures))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
