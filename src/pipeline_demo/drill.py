"""The Failure drill: crash one Batch partway, then inject two Late documents.

A SeaTunnel job is stopped while its Batch is reading; the Batch is recorded as
failed and the next Batch re-reads its window (the Cutoff did not move). Then
two Late Orders are written with last-updated times already behind the Modern
pipeline's Cutoff: one inside the Overlap window (the next Batch catches it)
and one outside it (missed). Both are also behind the Legacy pipeline's
Last-copied time, which has no Overlap window, so it misses both (ADR 0009).
"""

from __future__ import annotations

import time
import uuid
from datetime import timedelta

from pipeline_demo import batch, generator, stores

INSIDE_BY = timedelta(seconds=90)    # behind the Cutoff, within the 120 s Overlap window
OUTSIDE_BY = timedelta(seconds=300)  # behind the Cutoff, beyond the Overlap window


def crash_a_batch(attempts: int = 8, timeout_s: int = 600) -> dict:
    """Stops the SeaTunnel job of the next running Batch as soon as SeaTunnel
    reports it RUNNING (a live Batch's job lasts about 2 s, too short to wait
    for read counts). Returns what happened; retries on later Batches if a job
    finishes before it can be stopped."""
    tried: set[int] = set()
    deadline = time.monotonic() + timeout_s
    while len(tried) < attempts and time.monotonic() < deadline:
        running = [b for b in stores.batches()
                   if b["outcome"] == "running" and b["seatunnel_job_id"] and b["batch_number"] not in tried]
        if not running:
            time.sleep(0.1)
            continue
        target = running[-1]
        number, job_id = target["batch_number"], target["seatunnel_job_id"]
        tried.add(number)
        metrics, stop_deadline = {}, time.monotonic() + 30
        while time.monotonic() < stop_deadline:
            metrics = batch.job_metrics(job_id)
            if metrics.get("state") in batch.FINAL_STATES or not metrics.get("state"):
                break
            if metrics.get("state") == "RUNNING":
                batch.stop_job(job_id)
                break
            time.sleep(0.02)
        else:
            batch.stop_job(job_id)
        while True:  # wait for the Batch to record its outcome
            row = next(b for b in stores.batches() if b["batch_number"] == number)
            if row["outcome"] != "running":
                break
            time.sleep(1)
        if row["outcome"] == "failed":
            return {"crashed_batch": number, "seatunnel_job_id": job_id, "attempts": len(tried),
                    "documents_read_when_stopped": int(metrics.get("SourceReceivedCount") or 0),
                    "documents_written_when_stopped": int(metrics.get("SinkWriteCount") or 0)}
    raise RuntimeError(f"could not crash a Batch in {len(tried)} attempts")


def _legacy_last_copied():
    return stores._pg("SELECT last_copied FROM last_copied WHERE index_name = 'orders'")[0][0]


def inject_late_documents(after, timeout_s: int = 900) -> dict:
    """Waits for a Legacy Orders run that started after `after`, then for the
    first Modern Batch whose Cutoff is past that run's Last-copied time, and
    writes the two Late Orders before the next Batch starts."""
    deadline = time.monotonic() + timeout_s
    seen = after
    while time.monotonic() < deadline:
        runs = [r for r in stores.legacy_runs()
                if r["index_name"] == "orders" and r["outcome"] == "succeeded" and r["started_at"] > seen]
        if not runs:
            time.sleep(5)
            continue
        seen = max(r["started_at"] for r in runs)
        last_copied = _legacy_last_copied()
        # Time the documents against the newest Batch: an older one would leave
        # the next windows already run, so the Modern pipeline could not catch them.
        cutoff = None
        while time.monotonic() < deadline:
            done = [b["cutoff"] for b in stores.batches() if b["outcome"] == "succeeded"]
            if done and done[-1] > last_copied:
                cutoff = done[-1]
                break
            time.sleep(0.5)
        if cutoff is None:
            break
        inside, outside = cutoff - INSIDE_BY, cutoff - OUTSIDE_BY
        if inside < last_copied:
            break
        # Legacy has not copied that far yet behind this Cutoff: wait for its next run.
    else:
        raise TimeoutError("no Legacy Orders run and Modern Batch to place the Late documents between")
    if cutoff is None or inside >= last_copied:
        raise TimeoutError("no Modern Batch past the Legacy Last-copied time")
    docs = []
    for label, ts in (("inside_overlap", inside), ("outside_overlap", outside)):
        docs.append({
            "order_id": str(uuid.uuid4()), "investor": generator.investor_doc(1), "fund": generator.fund_doc("F01"),
            "side": "buy", "units": 10.0, "amount": 15.0, "status": "filled",
            "status_history": [{"status": "filled", "at": generator.fmt(ts)}],
            "created_at": generator.fmt(ts), "updated_at": generator.fmt(ts), "_label": label,
        })
    with stores.elasticsearch() as es:
        generator.bulk(es, "orders", [{k: v for k, v in d.items() if k != "_label"} for d in docs], refresh=True)
    return {
        "modern_cutoff_before_injection": cutoff.isoformat(sep=" "),
        "legacy_last_copied_before_injection": last_copied.isoformat(sep=" "),
        "injected_at": generator.utcnow().isoformat(sep=" "),
        "late_documents": [{"label": d["_label"], "order_id": d["order_id"], "updated_at": d["updated_at"],
                            "status": d["status"], "in_overlap": d["_label"] == "inside_overlap"} for d in docs],
    }


def where_are_they(late: list[dict]) -> list[dict]:
    """Adds whether each Late document reached StarRocks and Postgres."""
    ids = [d["order_id"] for d in late]
    with stores.starrocks("platform") as conn, conn.cursor() as cur:
        cur.execute("SELECT order_id FROM orders WHERE order_id IN %s", (ids,))
        in_sr = {r[0] for r in cur.fetchall()}
    in_pg = {r[0] for r in stores._pg("SELECT order_id FROM orders WHERE order_id = ANY(%s)", (ids,))}
    return [{**d, "in_starrocks": d["order_id"] in in_sr, "in_postgres": d["order_id"] in in_pg} for d in late]
