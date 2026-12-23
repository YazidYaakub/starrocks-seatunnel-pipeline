import random
from datetime import datetime, timedelta

from pipeline_demo.generator import fund_price_series, history_orders
from pipeline_demo.volume import TEST


def test_history_never_updates_after_it_ends():
    end = datetime(2026, 12, 22).date()
    start = datetime.combine(end - timedelta(days=TEST.history_days - 1), datetime.min.time())
    prices = fund_price_series(TEST, end, 7)
    docs = history_orders(TEST, prices, start, random.Random(1), 20_000)
    history_end = (start + timedelta(days=TEST.history_days)).strftime("%Y-%m-%d %H:%M:%S.%f")
    assert max(d["updated_at"] for d in docs) < history_end
