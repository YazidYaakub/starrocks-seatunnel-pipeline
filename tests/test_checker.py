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


INCREMENTAL = json.loads((Path(__file__).parent / "fixtures" / "incremental-pass.json").read_text())


def mutated_run(fn):
    recording = copy.deepcopy(INCREMENTAL)
    fn(recording)
    return check(recording)


def test_incremental_recording_with_a_failed_batch_passes():
    assert check(INCREMENTAL) == []


def test_cutoff_that_does_not_advance_fails():
    failures = mutated_run(lambda r: r["batches"][3].update(cutoff="2026-12-22 15:04:00"))
    assert any("does not move past" in f for f in failures)


def test_window_that_skips_the_overlap_fails():
    failures = mutated_run(lambda r: r["batches"][3].update(window_start="2026-12-22 15:04:00"))
    assert any("Batch 4: window starts" in f for f in failures)


def test_failed_batch_does_not_move_the_cutoff():
    # Batch 3 must start from Batch 1's Cutoff, not failed Batch 2's.
    failures = mutated_run(lambda r: r["batches"][2].update(window_start="2026-12-22 15:01:00"))
    assert any("Batch 3: window starts" in f for f in failures)


def test_stale_order_status_fails():
    failures = mutated_run(lambda r: r["order_status_counts"]["starrocks"].update(pending=600, filled=22900))
    assert any("status counts differ" in f for f in failures)


def test_published_recording_must_use_adr_0006_volume():
    failures = mutated_run(lambda r: r.update(published=True))
    assert any("ADR 0006" in f for f in failures)


def test_postgres_count_mismatch_fails():
    failures = mutated_run(lambda r: r["counts"]["orders"].update(postgres=25999))
    assert any("postgres has 25999" in f for f in failures)


def test_legacy_run_that_skips_its_last_copied_time_fails():
    failures = mutated_run(lambda r: r["legacy_runs"][3].update(last_copied_before="2026-12-22 15:06:00.000000"))
    assert any("Legacy run 4" in f and "expected the previous" in f for f in failures)


def test_failed_legacy_run_that_moves_last_copied_time_fails():
    failures = mutated_run(lambda r: r["legacy_runs"][2].update(last_copied_after="2026-12-22 15:09:00.000000"))
    assert any("failed but moved" in f for f in failures)


def test_benchmark_with_different_answers_fails():
    failures = mutated_run(lambda r: r["benchmark"]["questions"][0].update(answers_match=False))
    assert any("answers differ" in f for f in failures)


def test_published_run_needs_legacy_and_benchmark():
    def strip(r):
        r.update(published=True)
        r.pop("legacy_runs"); r.pop("benchmark")
    failures = mutated_run(strip)
    assert any("no Legacy pipeline runs" in f for f in failures)
    assert any("both Benchmark questions" in f for f in failures)
