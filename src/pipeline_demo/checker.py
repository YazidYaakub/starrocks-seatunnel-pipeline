"""Checks a Recording before it may be shown in a Replay.

The checker is the honesty gate: a Recording that fails is never published.
Invariants grow ticket by ticket (Cutoffs in 03, Postgres in 05, drills in 07).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

SCHEMA_VERSION = 1
KINDS = {"tracer", "run", "drill"}
BATCH_OUTCOMES = {"succeeded", "failed"}


def check(recording: dict) -> list[str]:
    """Returns a list of failures; an empty list means the Recording passes."""
    failures: list[str] = []

    if recording.get("schema_version") != SCHEMA_VERSION:
        return [f"unknown schema_version {recording.get('schema_version')!r}, expected {SCHEMA_VERSION}"]
    if recording.get("kind") not in KINDS:
        failures.append(f"unknown kind {recording.get('kind')!r}")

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
            failures.append(
                f"Batch {n}: read {batch.get('documents_read')} documents but wrote {batch.get('documents_written')}"
            )

    for index, counts in (recording.get("counts") or {}).items():
        source = counts.get("elasticsearch")
        for store, value in counts.items():
            if store != "elasticsearch" and value != source:
                failures.append(f"{index}: {store} has {value}, Elasticsearch has {source}")
    if not recording.get("counts"):
        failures.append("no final counts recorded")

    for index, per_store in (recording.get("duplicates") or {}).items():
        for store, value in per_store.items():
            if value:
                failures.append(f"{index}: {value} duplicate rows in {store}")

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
