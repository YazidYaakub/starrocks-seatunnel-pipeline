"""The Run controller: `make run` and `make drill`.

Starts the stack, loads the platform history if it is not already there, runs
the Modern pipeline (Airflow-scheduled SeaTunnel Batches into StarRocks) and the
Legacy pipeline (scheduled Python jobs into Postgres) side by side while live
Orders arrive, samples container memory and CPU, then writes a Recording and
checks it. A clean Run also times the Benchmark questions; a Failure drill
crashes one Batch and injects two Late documents instead.

A Recording that passes the checker at the published volume is copied to
recordings/ (with --publish); one that fails is never published.

    uv run python -m pipeline_demo.run --kind run --volume test --live-seconds 300
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from datetime import datetime

from pipeline_demo import batch, benchmark, checker, drill, generator, legacy, metabase, stores, superset
from pipeline_demo.volume import VOLUMES

VERSIONS = {"seatunnel": "3.1.0", "starrocks": "4.2.1", "elasticsearch": "8.19.26", "airflow": "3.4.1",
            "postgres": "17.12"}
DAG = "seatunnel_batches"
TABLE_KEYS = {"orders": "order_id", "deposits": "deposit_id", "fund_prices": "price_id"}


def iso(v):
    return v.isoformat(sep=" ") if isinstance(v, datetime) else v


def sh(*args: str) -> str:
    return subprocess.run(args, cwd=stores.REPO_ROOT, check=True, capture_output=True, text=True).stdout


def compose(*args: str) -> str:
    return sh("docker", "compose", "--profile", "legacy", *args)


def airflow(*args: str) -> None:
    sh("docker", "compose", "exec", "-T", "airflow", "airflow", *args)


def machine() -> str:
    if os.environ.get("RUN_MACHINE"):
        return os.environ["RUN_MACHINE"]
    try:
        kb = int(next(l for l in open("/proc/meminfo") if l.startswith("MemTotal")).split()[1])
        mem = f"{round(kb / 1024 / 1024)} GB"
    except OSError:
        mem = "unknown memory"
    return f"{os.cpu_count()} vCPU, {mem}, {platform.system()} {platform.machine()}"


# --- waiting -----------------------------------------------------------------

def wait_for_batch(after: datetime | None, timeout_s: int) -> dict:
    """Waits for a succeeded Batch whose Cutoff is later than `after`; with
    None, for the first succeeded Batch."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        done = [b for b in stores.batches() if b["outcome"] == "succeeded"]
        if after is None and done:
            return done[0]
        for b in reversed(done):
            if after is not None and b["cutoff"] > after:
                return b
        time.sleep(5)
    raise TimeoutError(f"no succeeded Batch with Cutoff after {after} within {timeout_s}s")


def wait_for_legacy(last_change: dict[str, datetime], timeout_s: int) -> None:
    """Waits until every index has a succeeded Legacy run that started after
    that index last changed in Elasticsearch."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        runs = stores.legacy_runs()
        if all(any(r["index_name"] == i and r["outcome"] == "succeeded" and r["started_at"] > t for r in runs)
               for i, t in last_change.items()):
            return
        time.sleep(10)
    raise TimeoutError(f"Legacy pipeline did not catch up within {timeout_s}s")


def wait_until_idle(rows, timeout_s: int = 600) -> None:
    deadline = time.monotonic() + timeout_s
    while any(r["outcome"] == "running" for r in rows()) and time.monotonic() < deadline:
        time.sleep(5)


# --- sampling ----------------------------------------------------------------

def _mb(text: str) -> float:
    value = text.strip()
    for unit, factor in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("GB", 1000), ("MB", 1), ("kB", 0.001), ("B", 1 / 1048576)):
        if value.endswith(unit):
            return round(float(value[: -len(unit)]) * factor, 1)
    return 0.0


def resources_now() -> dict:
    out = sh("docker", "stats", "--no-stream", "--format", "{{json .}}")
    containers = {}
    for line in out.splitlines():
        row = json.loads(line)
        name = row["Name"].removeprefix("pipeline-demo-").removesuffix("-1")
        containers[name] = {"mem_mb": _mb(row["MemUsage"].split("/")[0]), "cpu_pct": float(row["CPUPerc"].rstrip("%") or 0)}
    return containers


class Sampler:
    """Calls `fn` every `every` seconds on a thread until stopped."""

    def __init__(self, fn, every: float):
        self.fn, self.every, self.samples = fn, every, []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self._stop.is_set():
            try:
                sample = self.fn()
                if sample:
                    self.samples.append(sample)
            except Exception as exc:  # a missed sample must not end the Run
                print(f"  sample skipped: {exc}")
            self._stop.wait(self.every)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._thread.join()
        return self.samples


# --- the Run -----------------------------------------------------------------

def job_log(job_id: str | None, limit: int = 40) -> list[str]:
    """The SeaTunnel server's log lines for one job: its per-job log file
    through the REST API, else the server's console output filtered by job id."""
    if not job_id:
        return []
    lines: list[str] = []
    try:
        import httpx
        with httpx.Client(base_url=batch.SEATUNNEL_URL, timeout=10) as st:
            files = st.get("/logs", params={"format": "json"}).json()
            link = next((f["logLink"] for f in files if job_id in f.get("logName", "")), None)
            if link:
                lines = st.get("/logs/" + link.rsplit("/", 1)[-1]).text.splitlines()
    except Exception:
        lines = []
    if not lines:
        # the per-job log file inside the server (routingAppender, see seatunnel/Dockerfile)
        try:
            lines = compose("exec", "-T", "seatunnel-server", "sh", "-c",
                            f"cat logs/job-{job_id}.log 2>/dev/null || grep -h '{job_id}' logs/*.log").splitlines()
        except Exception:
            lines = []
    keep = [l for l in lines if any(k in l for k in ("Total", "Read Count", "Write Count", "FINISHED", "FAILED",
                                                       "CANCEL", "RUNNING", "Elasticsearch", "StarRocks", "Stream"))]
    return (keep or lines)[-limit:]


def table_definitions() -> str:
    """The Bronze tables as written in the repo, then the Silver tables as dbt built them."""
    text = (stores.REPO_ROOT / "starrocks" / "schema.sql").read_text()
    bronze = text.split("-- One row per Batch")[0].strip()
    return f"{bronze}\n\n-- Silver layer, as dbt built it\n{stores.silver_definitions()}"


def history_present(volume) -> bool:
    """True if Elasticsearch already holds this volume's history in the current
    document shape (nested since ADR 0010), so loading it again can be skipped."""
    expected = {"orders": volume.orders, "deposits": volume.deposits,
                "fund_prices": volume.funds * volume.history_days}
    try:
        with stores.elasticsearch() as es:
            mapping = es.get("/orders/_mapping").raise_for_status().json()["orders"]["mappings"]["properties"]
        if "properties" not in mapping.get("investor", {}) or "status_history" not in mapping:
            return False  # an older, flat document shape: load the history again
        return all(stores.es_count(i) == n for i, n in expected.items())
    except Exception:
        return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", choices=("run", "drill"), default="run")
    ap.add_argument("--volume", choices=VOLUMES, default="published")
    ap.add_argument("--live-seconds", type=int, default=600)
    ap.add_argument("--publish", action="store_true", help="copy a passing published Recording to recordings/")
    args = ap.parse_args()
    volume = VOLUMES[args.volume]
    out = stores.REPO_ROOT / "out" / f"{args.kind}-{args.volume}.json"
    started_at = generator.utcnow()

    print("starting the stack ...")
    compose("up", "-d", "--build", "--wait", "elasticsearch", "starrocks", "seatunnel-server", "postgres", "airflow",
            "superset", "metabase")
    stores.wait_until_ready()
    airflow("dags", "pause", DAG)
    compose("stop", "legacy")
    resources = Sampler(lambda: {"at": iso(generator.utcnow()), "containers": resources_now()}, 15).start()

    timings = {}
    if history_present(volume):
        print(f"{args.volume} history already in Elasticsearch, reusing it")
        timings["history_load_s"] = None
    else:
        print(f"loading {args.volume} history into Elasticsearch ...")
        t = time.monotonic()
        with stores.elasticsearch() as es:
            print(f"  {generator.load_history(es, volume)}")
        timings["history_load_s"] = round(time.monotonic() - t, 1)
    stores.apply_starrocks_schema()
    stores.reset_starrocks_layers()
    stores.prepare_postgres()
    history_end = generator.utcnow()

    print("Modern pipeline: unpausing the Batch DAG; the first Batch copies the whole history ...")
    t = time.monotonic()
    airflow("dags", "unpause", DAG)
    first = wait_for_batch(None, timeout_s=3600)
    timings["first_batch_s"] = round(time.monotonic() - t, 1)
    print(f"  {first['documents_written']} documents in {timings['first_batch_s']}s")

    # The Legacy pipeline's first copy happens before live Orders too, so both
    # pipelines start the live part caught up.
    print("Legacy pipeline: first copy of every index ...")
    t = time.monotonic()
    for index in legacy.SCHEDULE_MINUTES:
        print(f"  {legacy.copy_index(index)}")
    timings["legacy_first_copy_s"] = round(time.monotonic() - t, 1)
    compose("up", "-d", "--build", "legacy")
    print(f"  done in {timings['legacy_first_copy_s']}s; schedule {legacy.SCHEDULE_MINUTES}")

    live_start = generator.utcnow()

    def freshness():
        # Only once live Orders have reached a store; before that its newest row
        # is from the history and says nothing about the pipeline.
        now = generator.utcnow()
        since_live = (now - live_start).total_seconds()
        ages = {"freshness_s": stores.freshness_seconds(now),
                "postgres_freshness_s": stores.postgres_freshness_seconds(now)}
        ages = {k: (v if v is not None and v <= since_live else None) for k, v in ages.items()}
        return {"at": iso(now), **ages} if any(v is not None for v in ages.values()) else None

    fresh = Sampler(freshness, 10).start()

    drill_result: dict = {}
    drill_errors: list[str] = []

    def run_drill():
        try:
            time.sleep(90)
            print("  drill: crashing one Batch ...")
            crash = drill.crash_a_batch()
            print(f"  drill: {crash}")
            drill_result.update(crash)
            print("  drill: waiting to inject two Late documents ...")
            late = drill.inject_late_documents(after=generator.utcnow())
            print(f"  drill: injected {[d['label'] for d in late['late_documents']]}")
            drill_result.update(late)
        except Exception as exc:
            drill_errors.append(f"{type(exc).__name__}: {exc}")
            print(f"  drill FAILED: {drill_errors[-1]}")

    drill_thread = threading.Thread(target=run_drill, daemon=True)
    if args.kind == "drill":
        drill_thread.start()

    print(f"live Orders for {args.live_seconds}s ...")
    with stores.elasticsearch() as es:
        live = generator.run_live(es, volume, args.live_seconds)
    live_end = generator.utcnow()
    freshness_samples = fresh.stop()
    print(f"  {live}")
    if args.kind == "drill":
        drill_thread.join(timeout=900)

    print("waiting for both pipelines to catch up ...")
    last_write = max(live_end, datetime.fromisoformat(drill_result.get("injected_at", live_end.isoformat())))
    wait_for_batch(last_write, timeout_s=600)
    wait_for_legacy({"orders": live_end, "deposits": history_end, "fund_prices": history_end}, timeout_s=1800)
    airflow("dags", "pause", DAG)
    wait_until_idle(stores.batches)
    compose("stop", "legacy")
    wait_until_idle(stores.legacy_runs)

    reference = generator.utcnow()
    print("building the Superset dashboard on the Gold layer ...")
    superset.wait_until_ready()
    built = superset.build(reference)
    print("building the Metabase dashboard on Postgres ...")
    metabase.wait_until_ready()
    built_mb = metabase.build(reference)
    bench, dashboards = None, None
    if args.kind == "run":
        print("timing the Benchmark questions on Silver, Gold and Postgres ...")
        bench = benchmark.run(reference)
        for q in bench["questions"]:
            print(f"  {q['id']}: match={q['answers_match']} "
                  f"gold={q.get('gold_matches')} silver={q.get('starrocks_median_ms')}ms "
                  f"gold={q.get('gold_median_ms')}ms postgres={q.get('postgres_median_ms')}ms")
        print("timing the Superset dashboard on Gold, cache off ...")
        dashboards = {"superset": superset.measure(built, out.with_name(f"{out.stem}-superset.jpg"))}
        print("timing the Metabase dashboard on Postgres, cache off ...")
        dashboards["metabase"] = metabase.measure(built_mb, out.with_name(f"{out.stem}-metabase.jpg"))
        for tool, d in dashboards.items():
            for ch in d["charts"]:
                print(f"  {tool} {ch['id']}: {ch['median_ms']}ms, {ch['rows']} rows")
    resource_samples = resources.stop()

    counts, duplicates = {}, {}
    for table, key in TABLE_KEYS.items():
        rows, dups = stores.starrocks_counts(table, key)
        pg_rows, pg_dups = stores.postgres_counts(table, key)
        counts[table] = {"elasticsearch": stores.es_count(table), "starrocks": rows, "postgres": pg_rows}
        duplicates[table] = {"starrocks": dups, "postgres": pg_dups}

    batches = []
    for b in stores.batches():
        duration = (b["finished_at"] - b["started_at"]).total_seconds() if b["finished_at"] else None
        batches.append({
            "number": b["batch_number"], "window_start": iso(b["window_start"]), "cutoff": iso(b["cutoff"]),
            "started_at": iso(b["started_at"]), "duration_s": duration, "outcome": b["outcome"],
            "documents_read": b["documents_read"], "documents_written": b["documents_written"],
            "seatunnel_job_id": b["seatunnel_job_id"], "note": b["note"],
            "steps_s": json.loads(b["steps_s"] or "{}"), "dbt_tests": json.loads(b["dbt_tests"] or "[]"),
            # the same function built the job Airflow submitted for this window
            "job_config": batch.job_config(b["window_start"], b["cutoff"], b["batch_number"]),
            "log_excerpt": job_log(b["seatunnel_job_id"]),
        })

    peaks = {}
    for s in resource_samples:
        for name, c in s["containers"].items():
            peak = peaks.setdefault(name, {"mem_mb": 0.0, "cpu_pct": 0.0})
            peak["mem_mb"] = max(peak["mem_mb"], c["mem_mb"])
            peak["cpu_pct"] = max(peak["cpu_pct"], c["cpu_pct"])
    total_peak = max((sum(c["mem_mb"] for c in s["containers"].values()) for s in resource_samples), default=None)

    recording = {
        "schema_version": checker.SCHEMA_VERSION,
        "kind": args.kind,
        "published": args.volume == "published",
        "started_at": iso(started_at),
        "finished_at": iso(generator.utcnow()),
        "versions": VERSIONS,
        "machine": machine(),
        "volume": volume.as_dict(),
        "overlap_s": int(batch.OVERLAP.total_seconds()),
        "timings": timings,
        "live": {**live, "started_at": iso(live_start), "ended_at": iso(live_end)},
        "table_definitions": table_definitions(),
        "batches": batches,
        "freshness": freshness_samples,
        "counts": counts,
        "duplicates": duplicates,
        "legacy_schedule_minutes": legacy.SCHEDULE_MINUTES,
        "legacy_runs": [{k: iso(v) for k, v in r.items()} for r in stores.legacy_runs()],
        "order_status_counts": {"elasticsearch": stores.es_status_counts(),
                                "starrocks": stores.starrocks_status_counts(),
                                "postgres": stores.postgres_status_counts()},
        "resources": {"every_s": 15, "peak_total_mem_mb": total_peak, "peak_per_container": peaks,
                      "samples": resource_samples},
    }
    if bench:
        recording["benchmark"] = bench
    if dashboards:
        recording["dashboards"] = dashboards
    # The drill's Late documents are meant to differ between the stores; the
    # comparison leaves them out and the drill checks account for them.
    late_ids = tuple(d["order_id"] for d in drill_result.get("late_documents") or [])
    recording["silver_vs_postgres"] = stores.silver_vs_postgres(late_ids)
    if args.kind == "drill":
        if drill_result.get("late_documents"):
            drill_result["late_documents"] = drill.where_are_they(drill_result["late_documents"])
        recording["drill"] = {**drill_result, "errors": drill_errors}

    failures = checker.check(recording)
    recording["check"] = {"passed": not failures, "failures": failures}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(recording, indent=2, default=str) + "\n")
    print(f"Recording written to {out}")
    if failures:
        print("FAIL, not published\n  - " + "\n  - ".join(failures))
        return 1
    print("PASS")
    if args.publish and recording["published"]:
        target = stores.REPO_ROOT / "recordings" / f"{args.kind}.json"
        target.parent.mkdir(exist_ok=True)
        # dashboard images travel with the Recording, named after it
        for tool, d in (recording.get("dashboards") or {}).items():
            name = f"{args.kind}-{tool}{Path(d['image']).suffix}"
            shutil.copyfile(out.with_name(d["image"]), target.with_name(name))
            d["image"] = name
        target.write_text(json.dumps(recording, indent=2, default=str) + "\n")
        print(f"published to {target}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as e:
        # the commands run with captured output; show why the failing one failed
        print((e.stderr or e.stdout or "")[-4000:], file=sys.stderr)
        raise
