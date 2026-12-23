import copy
import random
from datetime import datetime, timedelta

from pipeline_demo import generator
from pipeline_demo.generator import fund_price_series, history_orders, launch_orders
from pipeline_demo.volume import TEST


def test_history_never_updates_after_it_ends():
    end = datetime(2026, 12, 22).date()
    start = datetime.combine(end - timedelta(days=TEST.history_days - 1), datetime.min.time())
    prices = fund_price_series(TEST, end, 7)
    docs = history_orders(TEST, prices, start, random.Random(1), 20_000)
    history_end = (start + timedelta(days=TEST.history_days)).strftime("%Y-%m-%d %H:%M:%S.%f")
    assert max(d["updated_at"] for d in docs) < history_end


def _history_is_consistent(order):
    history = order["status_history"]
    assert [e["at"] for e in history] == sorted(e["at"] for e in history)
    assert history[-1]["status"] == order["status"]
    assert history[-1]["at"] == order["updated_at"]


def test_orders_are_nested_with_a_consistent_status_history():
    end = datetime(2026, 12, 22).date()
    start = datetime.combine(end - timedelta(days=TEST.history_days - 1), datetime.min.time())
    prices = fund_price_series(TEST, end, 7)
    for order in history_orders(TEST, prices, start, random.Random(2), 500) + launch_orders(TEST, prices, start):
        assert set(order["investor"]) == {"investor_id", "country", "risk_profile"}
        assert set(order["fund"]) == {"fund_id", "name", "currency"}
        assert order["status_history"][0]["status"] == "pending"
        _history_is_consistent(order)


def test_live_status_changes_are_added_to_the_status_history(monkeypatch):
    written = []
    monkeypatch.setattr(generator, "bulk", lambda es, index, docs, refresh=False: written.extend(copy.deepcopy(docs)))
    generator.run_live(None, TEST, seconds=2.5, settle_after=(0, 0.5))
    settled = [o for o in written if o["status"] != "pending"]
    assert settled, "no live Order changed status"
    for order in written:
        _history_is_consistent(order)
    assert all([e["status"] for e in o["status_history"]] == ["pending", o["status"]] for o in settled)
