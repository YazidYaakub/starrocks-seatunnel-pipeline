"""The checker is the gate between a Run and the Replay: it must pass good Recordings and catch bad ones."""

import copy
import json
from pathlib import Path

from pipeline_demo.checker import check

GOOD = json.loads((Path(__file__).parent / "fixtures" / "tracer-pass.json").read_text())


def mutated(fn):
    recording = copy.deepcopy(GOOD)
    fn(recording)
    return check(recording)


def test_good_recording_passes():
    assert check(GOOD) == []


def test_wrong_starrocks_count_fails():
    failures = mutated(lambda r: r["counts"]["orders"].update(starrocks=199))
    assert any("starrocks has 199" in f for f in failures)


def test_duplicate_orders_fail():
    failures = mutated(lambda r: r["duplicates"]["orders"].update(starrocks=3))
    assert any("duplicate" in f for f in failures)


def test_batch_that_lost_documents_fails():
    failures = mutated(lambda r: r["batches"][0].update(documents_written=150))
    assert any("Batch 1" in f for f in failures)


def test_unknown_schema_version_is_rejected():
    failures = mutated(lambda r: r.update(schema_version=99))
    assert failures and "schema_version" in failures[0]


def test_recording_without_batches_fails():
    failures = mutated(lambda r: r.update(batches=[]))
    assert "no Batches recorded" in failures


def test_batch_without_recorded_counts_fails():
    failures = mutated(lambda r: r["batches"][0].update(documents_read=None, documents_written=None))
    assert any("not recorded" in f for f in failures)
