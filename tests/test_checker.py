"""The checker is the gate between a Run and the Replay: it must pass good Recordings and catch bad ones."""

import copy
import json
from pathlib import Path

from pipeline_demo.checker import check

GOOD = json.loads((Path(__file__).parent / "fixtures" / "run-pass.json").read_text())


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


INCREMENTAL = json.loads((Path(__file__).parent / "fixtures" / "run-pass.json").read_text())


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


DRILL = json.loads((Path(__file__).parent / "fixtures" / "drill-pass.json").read_text())


def mutated_drill(fn):
    recording = copy.deepcopy(DRILL)
    fn(recording)
    return check(recording)


def test_drill_passes():
    assert check(DRILL) == []


def test_drill_crashed_batch_must_be_failed():
    failures = mutated_drill(lambda r: r["batches"][1].update(outcome="succeeded", documents_read=1, documents_written=1))
    assert any("crashed Batch 2 is recorded as succeeded" in f for f in failures)


def test_drill_late_document_inside_overlap_must_reach_starrocks():
    def lose(r):
        r["drill"]["late_documents"][0]["in_starrocks"] = False
        r["counts"]["orders"]["starrocks"] = 26000
        r["order_status_counts"]["starrocks"]["filled"] = 23000
    assert any("inside_overlap missing from StarRocks" in f for f in mutated_drill(lose))


def test_drill_late_document_outside_overlap_must_be_missed():
    def catch(r):
        r["drill"]["late_documents"][1]["in_starrocks"] = True
        r["counts"]["orders"]["starrocks"] = 26002
        r["order_status_counts"]["starrocks"]["filled"] = 23002
    assert any("outside_overlap unexpectedly in StarRocks" in f for f in mutated_drill(catch))


def test_drill_counts_allow_only_the_reported_misses():
    failures = mutated_drill(lambda r: r["counts"]["orders"].update(starrocks=25999))
    assert any("expected 26001" in f for f in failures)


def test_drill_that_did_not_complete_fails():
    failures = mutated_drill(lambda r: r["drill"].update(errors=["TimeoutError: x"]))
    assert any("did not complete" in f for f in failures)


# --- Recording version 2: Silver against Postgres (ADR 0010) ----------------

RUN_V2 = json.loads((Path(__file__).parent / "fixtures" / "run-pass.json").read_text())
DRILL_V2 = json.loads((Path(__file__).parent / "fixtures" / "drill-pass.json").read_text())


def mutated_v2(fn, base=RUN_V2):
    recording = copy.deepcopy(base)
    fn(recording)
    return check(recording)


def test_v2_run_and_drill_pass():
    assert check(RUN_V2) == []
    assert check(DRILL_V2) == []


def test_v2_without_comparison_fails():
    failures = mutated_v2(lambda r: r.pop("silver_vs_postgres"))
    assert "no Silver against Postgres comparison recorded" in failures


def test_silver_row_count_differing_from_postgres_fails():
    failures = mutated_v2(lambda r: r["silver_vs_postgres"]["tables"]["orders"]["silver"].update(rows=1))
    assert any(f.startswith("orders: Silver has 1 rows") for f in failures)


def test_child_table_checksum_differing_from_postgres_fails():
    failures = mutated_v2(
        lambda r: r["silver_vs_postgres"]["tables"]["order_status_history"]["postgres"].update(checksum=5))
    assert any("order_status_history" in f and "checksums differ" in f for f in failures)


def test_comparison_missing_a_table_fails():
    failures = mutated_v2(lambda r: r["silver_vs_postgres"]["tables"].pop("deposits"))
    assert any(f.startswith("deposits: missing") for f in failures)


def test_comparison_may_only_leave_out_the_drills_late_documents():
    failures = mutated_v2(lambda r: r["silver_vs_postgres"].update(excluded_orders=["someone-else"]))
    assert any("leaves out Orders" in f for f in failures)
    failures = mutated_v2(lambda r: r["silver_vs_postgres"].update(excluded_orders=[]), base=DRILL_V2)
    assert any("leaves out Orders" in f for f in failures)


def test_version_1_is_rejected():
    failures = mutated_v2(lambda r: r.update(schema_version=1))
    assert failures and "schema_version" in failures[0]


# --- dbt tests per Batch (ticket 03), Gold layer (ticket 04) ------------------

def _first_succeeded(r):
    return next(b for b in r["batches"] if b["outcome"] == "succeeded")


def test_batch_that_succeeded_with_a_failing_dbt_test_fails():
    def fail_a_test(r):
        _first_succeeded(r)["dbt_tests"][0]["status"] = "fail"
    failures = mutated_v2(fail_a_test)
    assert any("dbt tests did not pass: unique_orders_order_id" in f for f in failures)


def test_batch_that_succeeded_without_dbt_test_results_fails():
    failures = mutated_v2(lambda r: _first_succeeded(r).update(dbt_tests=[]))
    assert any("no dbt test results" in f for f in failures)


def test_failed_batch_needs_no_dbt_test_results():
    assert any(b["outcome"] == "failed" and not b["dbt_tests"] for b in DRILL_V2["batches"])
    assert check(DRILL_V2) == []


def test_batch_without_step_durations_fails():
    failures = mutated_v2(lambda r: _first_succeeded(r)["steps_s"].pop("gold"))
    assert any("step durations missing for gold" in f for f in failures)


def test_gold_answer_differing_from_silver_fails():
    failures = mutated_v2(lambda r: r["benchmark"]["questions"][0].update(gold_matches=False))
    assert any("Gold answer differs" in f for f in failures)


def test_gold_timing_missing_fails():
    failures = mutated_v2(lambda r: r["benchmark"]["questions"][1].pop("gold_median_ms"))
    assert any("Gold timing missing" in f for f in failures)


# --- Dashboard load time (ticket 05) ------------------------------------------

def test_run_without_superset_load_times_fails():
    failures = mutated_v2(lambda r: r.pop("dashboards"))
    assert "no Superset Dashboard load times recorded" in failures


def test_run_missing_one_charts_load_time_fails():
    failures = mutated_v2(lambda r: r["dashboards"]["superset"]["charts"].pop())
    assert any(f.startswith("Superset: no Dashboard load time for") for f in failures)


def test_run_without_dashboard_image_fails():
    failures = mutated_v2(lambda r: r["dashboards"]["superset"].pop("image"))
    assert "Superset: no dashboard image" in failures


def test_drill_needs_no_dashboard_times():
    assert "dashboards" not in DRILL_V2 and check(DRILL_V2) == []


def test_run_without_metabase_load_times_fails():
    failures = mutated_v2(lambda r: r["dashboards"].pop("metabase"))
    assert "no Metabase Dashboard load times recorded" in failures


def test_metabase_chart_cut_off_below_the_answer_fails():
    def cap(r):
        r["dashboards"]["metabase"]["charts"][0]["rows"] = 2000
    failures = mutated_v2(cap)
    assert any("Metabase: " in f and "2000 rows" in f for f in failures)
