"""Checks a Recording before it may be shown in a Replay.

The checker is the honesty gate: a Recording that fails is never published.
Invariants grow ticket by ticket (Cutoffs in 03, volume in 04, Postgres in 05,
drills in 07).
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pipeline_demo.volume import PUBLISHED

# Version 2: nested documents, the Bronze, Silver and Gold layers, dashboards (ADR 0010).
SCHEMA_VERSION = 2
SUPPORTED_VERSIONS = {SCHEMA_VERSION}
FLAT_TABLES = ("orders", "order_status_history", "deposits", "fund_prices")
KINDS = {"run", "drill"}
BATCH_OUTCOMES = {"succeeded", "failed"}
EPOCH = datetime(1970, 1, 1)
TOLERANCE = timedelta(seconds=1)


def _ts(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _check_batches(recording: dict, failures: list[str]) -> None:
    batches = recording.get("batches") or []
    if not batches:
        failures.append("no Batches recorded")
    for batch in batches:
        n = batch.get("number")
        if batch.get("outcome") not in BATCH_OUTCOMES:
            failures.append(f"Batch {n}: unknown outcome {batch.get('outcome')!r}")
        read, written = batch.get("documents_read"), batch.get("documents_written")
        if batch.get("outcome") == "succeeded" and not (isinstance(read, int) and isinstance(written, int)):
            failures.append(f"Batch {n}: succeeded but documents read/written were not recorded")
        elif batch.get("outcome") == "succeeded" and read != written:
            failures.append(f"Batch {n}: read {read} documents but wrote {written}")

    if not all("cutoff" in b for b in batches):
        failures.append("Batches without a Cutoff recorded")
        return

    overlap = timedelta(seconds=recording.get("overlap_s", -1))
    if overlap < timedelta(0):
        failures.append("Batches have Cutoffs but no overlap_s is recorded")
        return
    numbers = [b.get("number") for b in batches]
    if numbers != sorted(numbers) or len(set(numbers)) != len(numbers):
        failures.append("Batch numbers are not unique and increasing")
    last_cutoff: datetime | None = None
    for batch in batches:
        n, cutoff, start = batch.get("number"), _ts(batch.get("cutoff")), _ts(batch.get("window_start"))
        expected = EPOCH if last_cutoff is None else last_cutoff - overlap
        if start is None or abs(start - expected) > TOLERANCE:
            failures.append(f"Batch {n}: window starts at {start}, expected {expected} "
                            "(previous succeeded Cutoff minus the Overlap window)")
        if batch.get("outcome") == "succeeded":
            if last_cutoff is not None and cutoff <= last_cutoff:
                failures.append(f"Batch {n}: Cutoff {cutoff} does not move past {last_cutoff}")
            last_cutoff = cutoff


def _check_legacy(recording: dict, failures: list[str]) -> None:
    """Each index's Last-copied time moves only on success, and each run starts
    from where the previous succeeded run left it (ADR 0009)."""
    last: dict[str, str | None] = {}
    for run in recording.get("legacy_runs") or []:
        index, rid = run.get("index_name"), run.get("run_id")
        before, after = run.get("last_copied_before"), run.get("last_copied_after")
        if run.get("outcome") not in BATCH_OUTCOMES:
            failures.append(f"Legacy run {rid} ({index}): outcome {run.get('outcome')!r}")
            continue
        if before != last.get(index):
            failures.append(f"Legacy run {rid} ({index}): started from {before}, "
                            f"expected the previous Last-copied time {last.get(index)}")
        if run["outcome"] == "failed":
            if after != before:
                failures.append(f"Legacy run {rid} ({index}): failed but moved the Last-copied time")
            continue
        if before and after and _ts(after) < _ts(before):
            failures.append(f"Legacy run {rid} ({index}): Last-copied time went backwards")
        if not isinstance(run.get("documents_copied"), int):
            failures.append(f"Legacy run {rid} ({index}): succeeded but documents copied were not recorded")
        last[index] = after


def _check_benchmark(recording: dict, failures: list[str]) -> None:
    for q in (recording.get("benchmark") or {}).get("questions", []):
        if not q.get("answers_match"):
            failures.append(f"Benchmark {q.get('id')}: StarRocks and Postgres answers differ")
        elif not (q.get("starrocks_median_ms") and q.get("postgres_median_ms")):
            failures.append(f"Benchmark {q.get('id')}: timings missing")


def _check_drill(recording: dict, failures: list[str]) -> dict[str, list[dict]]:
    """Failure drill invariants. Returns the Late documents each store is
    expected to be missing, so the count checks can allow for exactly those."""
    missing: dict[str, list[dict]] = {}
    if recording.get("kind") != "drill":
        return missing
    drill = recording.get("drill") or {}
    for error in drill.get("errors") or []:
        failures.append(f"drill did not complete: {error}")
    batches = {b.get("number"): b for b in recording.get("batches") or []}
    crashed = batches.get(drill.get("crashed_batch"))
    if not crashed:
        failures.append("drill: no crashed Batch recorded")
    else:
        if crashed.get("outcome") != "failed":
            failures.append(f"drill: crashed Batch {crashed['number']} is recorded as {crashed.get('outcome')}")
        covered = any(b.get("outcome") == "succeeded" and b["number"] > crashed["number"]
                      and _ts(b["window_start"]) <= _ts(crashed["window_start"])
                      and _ts(b["cutoff"]) >= _ts(crashed["cutoff"]) for b in batches.values())
        if not covered:
            failures.append(f"drill: no later Batch re-read the window of crashed Batch {crashed['number']}")
    late = drill.get("late_documents") or []
    if len(late) != 2 or {d.get("in_overlap") for d in late} != {True, False}:
        failures.append("drill: expected one Late document inside and one outside the Overlap window")
    for doc in late:
        if doc.get("in_starrocks") != bool(doc.get("in_overlap")):
            failures.append(f"drill: Late document {doc.get('label')} "
                            f"{'missing from' if doc.get('in_overlap') else 'unexpectedly in'} StarRocks")
        if doc.get("in_postgres"):
            failures.append(f"drill: Late document {doc.get('label')} reached Postgres, "
                            "but the Legacy pipeline has no Overlap window")
        for store in ("starrocks", "postgres"):
            if not doc.get(f"in_{store}"):
                missing.setdefault(store, []).append(doc)
    return missing


def _check_silver_vs_postgres(recording: dict, failures: list[str]) -> None:
    """Both pipelines flatten and split the same documents, so the Silver layer and
    Postgres must hold identical rows (ADR 0010). Only the drill's Late documents,
    which are meant to differ, may be left out of the comparison."""
    comparison = recording.get("silver_vs_postgres")
    if not comparison:
        failures.append("no Silver against Postgres comparison recorded")
        return
    late = {d.get("order_id") for d in (recording.get("drill") or {}).get("late_documents") or []}
    if set(comparison.get("excluded_orders") or []) != late:
        failures.append("Silver against Postgres comparison leaves out Orders other than the drill's Late documents")
    tables = comparison.get("tables") or {}
    for table in FLAT_TABLES:
        sides = tables.get(table)
        if not sides:
            failures.append(f"{table}: missing from the Silver against Postgres comparison")
            continue
        silver, postgres = sides.get("silver") or {}, sides.get("postgres") or {}
        if silver.get("rows") != postgres.get("rows"):
            failures.append(f"{table}: Silver has {silver.get('rows')} rows, Postgres has {postgres.get('rows')}")
        elif silver.get("checksum") != postgres.get("checksum"):
            failures.append(f"{table}: Silver and Postgres hold different rows (checksums differ)")


def _check_layers(recording: dict, failures: list[str]) -> None:
    """Version 2: every succeeded Batch ran the dbt tests, all of which passed,
    and timed its Bronze, Silver and Gold steps; Gold answers equal Silver's."""
    for batch in recording.get("batches") or []:
        if batch.get("outcome") != "succeeded":
            continue
        n, tests = batch.get("number"), batch.get("dbt_tests") or []
        if not tests:
            failures.append(f"Batch {n}: succeeded but no dbt test results recorded")
        failed = [t.get("test") for t in tests if t.get("status") != "pass"]
        if failed:
            failures.append(f"Batch {n}: succeeded although dbt tests did not pass: {', '.join(map(str, failed))}")
        missing = [step for step in ("bronze", "silver", "gold") if (batch.get("steps_s") or {}).get(step) is None]
        if missing:
            failures.append(f"Batch {n}: step durations missing for {', '.join(missing)}")
    for q in (recording.get("benchmark") or {}).get("questions", []):
        if not q.get("gold_matches"):
            failures.append(f"Benchmark {q.get('id')}: Gold answer differs from the answer computed on Silver")
        elif q.get("answers_match") and not q.get("gold_median_ms"):
            failures.append(f"Benchmark {q.get('id')}: Gold timing missing")


def _check_dashboards(recording: dict, failures: list[str]) -> None:
    """Version 2 Runs time each Benchmark question's chart on every dashboard
    tool, with an image of each dashboard."""
    answers = {q.get("id"): q.get("rows") for q in (recording.get("benchmark") or {}).get("questions", [])}
    questions = list(answers)
    if not questions:
        return
    tools = recording.get("dashboards") or {}
    for tool in ("superset", "metabase"):
        d = tools.get(tool)
        if not d:
            failures.append(f"no {tool.capitalize()} Dashboard load times recorded")
            continue
        timed = {c.get("id"): c.get("median_ms") for c in d.get("charts") or []}
        for q in questions:
            if not timed.get(q):
                failures.append(f"{tool.capitalize()}: no Dashboard load time for {q}")
        if not d.get("image"):
            failures.append(f"{tool.capitalize()}: no dashboard image")

    # Metabase charts the SQL answer row for row, so a chart with fewer rows than
    # the answer was cut off (Metabase caps results at 2,000 rows by default).
    # Superset pivots the answer, one row per day or hour, so it is not compared.
    for c in (tools.get("metabase") or {}).get("charts") or []:
        want = answers.get(c.get("id"))
        if want is not None and c.get("rows") != want:
            failures.append(f"Metabase: {c.get('id')} chart has {c.get('rows')} rows, the answer has {want}")


def check(recording: dict) -> list[str]:
    """Returns a list of failures; an empty list means the Recording passes."""
    failures: list[str] = []

    version = recording.get("schema_version")
    if version not in SUPPORTED_VERSIONS:
        return [f"unknown schema_version {version!r}, expected one of {sorted(SUPPORTED_VERSIONS)}"]
    if recording.get("kind") not in KINDS:
        failures.append(f"unknown kind {recording.get('kind')!r}")

    if recording.get("published"):
        if recording.get("volume") != PUBLISHED.as_dict():
            failures.append("published Recording does not use the ADR 0006 volume")
        if recording.get("kind") in ("run", "drill") and not recording.get("legacy_runs"):
            failures.append(f"published {recording['kind']} has no Legacy pipeline runs")
        if recording.get("kind") == "run":
            if len((recording.get("benchmark") or {}).get("questions", [])) != 2:
                failures.append("published Run does not time both Benchmark questions")

    _check_legacy(recording, failures)
    _check_benchmark(recording, failures)

    _check_batches(recording, failures)
    missing = _check_drill(recording, failures)
    if recording.get("kind") in ("run", "drill"):
        _check_silver_vs_postgres(recording, failures)
        _check_layers(recording, failures)
        _check_dashboards(recording, failures)

    if not recording.get("counts"):
        failures.append("no final counts recorded")
    for index, counts in (recording.get("counts") or {}).items():
        source = counts.get("elasticsearch")
        for store, value in counts.items():
            expected = source - (len(missing.get(store, [])) if index == "orders" and source is not None else 0)
            if store != "elasticsearch" and value != expected:
                failures.append(f"{index}: {store} has {value}, expected {expected} (Elasticsearch has {source})")

    for index, per_store in (recording.get("duplicates") or {}).items():
        for store, value in per_store.items():
            if value:
                failures.append(f"{index}: {value} duplicate rows in {store}")

    status = recording.get("order_status_counts")
    if status:
        source = status.get("elasticsearch")
        for store, value in status.items():
            if store == "elasticsearch":
                continue
            expected = dict(source)
            for doc in missing.get(store, []):
                expected[doc["status"]] = expected.get(doc["status"], 0) - 1
            if value != {k: v for k, v in expected.items() if v}:
                failures.append(f"Order status counts differ: {store} {value}, expected {expected}")

    return failures


def main(argv: list[str] | None = None) -> int:
    paths = argv if argv is not None else sys.argv[1:]
    if not paths:
        print("usage: check RECORDING.json [...]", file=sys.stderr)
        return 2
    worst = 0
    for path in paths:
        failures = check(json.loads(Path(path).read_text()))
        if failures:
            worst = 1
            print(f"FAIL {path}")
            for failure in failures:
                print(f"  - {failure}")
        else:
            print(f"PASS {path}")
    return worst


if __name__ == "__main__":
    raise SystemExit(main())
