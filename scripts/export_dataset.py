"""Rebuilds the history the recorded Run started from, checks it, and writes it as files.

Runs the generator's own loading code with files in place of Elasticsearch. The live
Orders written during the Run depend on the clock, so they cannot be rebuilt.
The "Publish the dataset" workflow attaches the files to a GitHub Release.
"""

from __future__ import annotations

import argparse
import gzip
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import httpx

from pipeline_demo import generator
from pipeline_demo.volume import VOLUMES, Volume


class NoElasticsearch:
    """Answers the few requests load_history makes itself."""

    base_url = "http://localhost"

    def post(self, path: str) -> httpx.Response:
        return httpx.Response(200, request=httpx.Request("POST", self.base_url + path))


def export(out: Path, volume: Volume, today: datetime) -> tuple[dict[str, int], Counter]:
    out.mkdir(parents=True, exist_ok=True)
    files = {i: gzip.open(out / f"{i}.jsonl.gz", "wt", compresslevel=6) for i in generator.INDICES}
    statuses: Counter = Counter()

    def write(_es, index: str, docs: list[dict], refresh: bool = False) -> int:
        files[index].writelines(json.dumps(doc) + "\n" for doc in docs)
        statuses.update(doc["status"] for doc in docs if "status" in doc)
        return len(docs)

    generator.reset_indices = lambda _es: None
    generator.bulk = write
    generator.utcnow = lambda: today
    try:
        # One worker, so documents are written one chunk at a time and always in the same order.
        return generator.load_history(NoElasticsearch(), volume, workers=1), statuses
    finally:
        for file in files.values():
            file.close()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("out/dataset"))
    ap.add_argument("--volume", choices=VOLUMES, default="published")
    args = ap.parse_args()
    run = json.loads(Path("recordings/run.json").read_text())
    written, statuses = export(args.out, VOLUMES[args.volume], datetime.fromisoformat(run["started_at"]))
    print(written, dict(statuses))

    if args.volume == "published":
        # The Run ended with this history plus its live Orders, some of them settled.
        settled = run["live"]["updated"]
        for status, count in run["order_status_counts"]["elasticsearch"].items():
            if status != "pending" and not 0 <= count - statuses[status] <= settled:
                raise SystemExit(f"{status}: {statuses[status]} Orders, the recorded Run ended with {count}")
        expected = {i: c["elasticsearch"] for i, c in run["counts"].items()}
        expected["orders"] -= run["live"]["inserted"]
        if written != expected:
            raise SystemExit(f"wrote {written}, the recorded Run started from {expected}")
        print("matches the recorded Run")


if __name__ == "__main__":
    main()
