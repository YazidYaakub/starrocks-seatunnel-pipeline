"""Writes the fictional investment platform into Elasticsearch.

History: Fund prices for every Fund and day, Deposits, and Orders whose amount
uses that day's Fund price. Live: new pending Orders arrive at a steady rate and
earlier pending Orders later become filled or cancelled (ADR 0005).

Documents are nested the way the original platform's were (ADR 0010): Orders and
Deposits carry an `investor` object, Orders and Fund prices a `fund` object, and
each Order a Status history array that only ever grows and whose last entry is
its current status.

All timestamps are naive UTC, formatted to the microsecond.
"""

from __future__ import annotations

import json
import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache

import httpx

from pipeline_demo.volume import Volume

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
ES_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
BULK_DOCS = 5_000

_ts = {"type": "date", "format": ES_TIMESTAMP_FORMAT}
_investor = {"type": "object", "properties": {
    "investor_id": {"type": "keyword"}, "country": {"type": "keyword"}, "risk_profile": {"type": "keyword"}}}
_fund = {"type": "object", "properties": {
    "fund_id": {"type": "keyword"}, "name": {"type": "keyword"}, "currency": {"type": "keyword"}}}

MAPPINGS = {
    "orders": {
        "order_id": {"type": "keyword"},
        "investor": _investor,
        "fund": _fund,
        "side": {"type": "keyword"},
        "units": {"type": "double"},
        "amount": {"type": "double"},
        "status": {"type": "keyword"},
        "status_history": {"type": "object", "properties": {"status": {"type": "keyword"}, "at": _ts}},
        "created_at": _ts,
        "updated_at": _ts,
    },
    "deposits": {
        "deposit_id": {"type": "keyword"},
        "investor": _investor,
        "amount": {"type": "double"},
        "created_at": _ts,
        "updated_at": _ts,
    },
    "fund_prices": {
        "price_id": {"type": "keyword"},
        "fund": _fund,
        "price_date": {"type": "date", "format": "yyyy-MM-dd"},
        "price": {"type": "double"},
        "updated_at": _ts,
    },
}
# Fields holding a nested object or array; both pipelines flatten or split them.
NESTED = {"orders": ("investor", "fund", "status_history"), "deposits": ("investor",), "fund_prices": ("fund",)}
INDICES = tuple(MAPPINGS)
KEYS = {"orders": "order_id", "deposits": "deposit_id", "fund_prices": "price_id"}


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def fmt(ts: datetime) -> str:
    return ts.strftime(TIMESTAMP_FORMAT)


def fund_ids(volume: Volume) -> list[str]:
    return [f"F{n:02d}" for n in range(1, volume.funds + 1)]


COUNTRIES = ("MY", "SG", "ID", "TH", "PH", "VN", "GB", "AE")
RISK_PROFILES = ("conservative", "balanced", "growth")
CURRENCIES = ("MYR", "USD", "SGD")
FUND_THEMES = ("Global Equity", "Asia Income", "Sukuk", "Tech Growth", "Balanced",
               "Dividend", "Money Market", "ESG Leaders", "Emerging Markets", "Gold")


@lru_cache(maxsize=None)
def _investor(number: int) -> tuple[str, str, str]:
    rng = random.Random(f"investor-{number}")
    return f"I{number:06d}", rng.choice(COUNTRIES), rng.choice(RISK_PROFILES)


def investor_doc(number: int) -> dict:
    """The same Investor always has the same country and risk profile."""
    investor_id, country, risk_profile = _investor(number)
    return {"investor_id": investor_id, "country": country, "risk_profile": risk_profile}


def fund_doc(fund_id: str) -> dict:
    n = int(fund_id[1:])
    return {"fund_id": fund_id, "name": f"{FUND_THEMES[(n - 1) % len(FUND_THEMES)]} Fund {n}",
            "currency": CURRENCIES[(n - 1) % len(CURRENCIES)]}


def reset_indices(es: httpx.Client) -> None:
    for index, props in MAPPINGS.items():
        es.delete(f"/{index}", params={"ignore_unavailable": "true"}).raise_for_status()
        es.put(f"/{index}", json={
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"dynamic": "strict", "properties": props},
        }).raise_for_status()


def bulk(es: httpx.Client, index: str, docs: list[dict], refresh: bool = False) -> int:
    lines = []
    for doc in docs:
        lines.append(json.dumps({"index": {"_index": index, "_id": doc[KEYS[index]]}}))
        lines.append(json.dumps(doc))
    resp = es.post("/_bulk", params={"refresh": "wait_for"} if refresh else None,
                   content="\n".join(lines) + "\n", headers={"Content-Type": "application/x-ndjson"})
    resp.raise_for_status()
    body = resp.json()
    if body.get("errors"):
        first = next(i for i in body["items"] if i["index"].get("error"))
        raise RuntimeError(f"Elasticsearch rejected a document in {index}: {first['index']['error']}")
    return len(body["items"])


# --- history -----------------------------------------------------------------

def fund_price_series(volume: Volume, end: date, seed: int) -> dict[tuple[str, date], float]:
    """A daily random walk per Fund ending yesterday."""
    rng = random.Random(seed)
    prices: dict[tuple[str, date], float] = {}
    start = end - timedelta(days=volume.history_days - 1)
    for fund in fund_ids(volume):
        price = rng.uniform(0.9, 2.5)
        for d in range(volume.history_days):
            day = start + timedelta(days=d)
            price = max(0.2, price * (1 + rng.gauss(0.0002, 0.008)))
            prices[(fund, day)] = round(price, 4)
    return prices


def history_orders(volume: Volume, prices: dict, start: datetime, rng: random.Random, n: int) -> list[dict]:
    funds = fund_ids(volume)
    span = volume.history_days * 86_400
    # History ends at midnight UTC; no update may land after it, or a copy that saves the
    # newest update time would sit in the future and skip the first live Orders.
    history_end = start + timedelta(seconds=span) - timedelta(microseconds=1)
    docs = []
    for _ in range(n):
        created = start + timedelta(seconds=rng.uniform(0, span))
        fund = rng.choice(funds)
        price = prices[(fund, created.date())]
        units = round(rng.uniform(1, 500), 4)
        status = rng.choices(("filled", "cancelled"), weights=(0.9, 0.1))[0]
        updated = min(created + timedelta(seconds=rng.randint(5, 600)), history_end)
        docs.append({
            "order_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "investor": investor_doc(rng.randint(1, volume.investors)),
            "fund": fund_doc(fund),
            "side": rng.choices(("buy", "sell"), weights=(0.65, 0.35))[0],
            "units": units,
            "amount": round(units * price, 2),
            "status": status,
            "status_history": [{"status": "pending", "at": fmt(created)}, {"status": status, "at": fmt(updated)}],
            "created_at": fmt(created),
            "updated_at": fmt(updated),
        })
    return docs


LAUNCH_UNITS = 50_000


def launch_orders(volume: Volume, prices: dict, start: datetime) -> list[dict]:
    """One large filled buy per Fund at the start of history, so units held never
    go below zero (Investors cannot sell units nobody holds yet)."""
    docs = []
    for n, fund_id in enumerate(fund_ids(volume)):
        created = start + timedelta(minutes=1 + n)
        filled = created + timedelta(seconds=30)
        docs.append({
            "order_id": str(uuid.UUID(int=n + 1)),
            "investor": investor_doc(0),
            "fund": fund_doc(fund_id),
            "side": "buy",
            "units": float(LAUNCH_UNITS),
            "amount": round(LAUNCH_UNITS * prices[(fund_id, created.date())], 2),
            "status": "filled",
            "status_history": [{"status": "pending", "at": fmt(created)}, {"status": "filled", "at": fmt(filled)}],
            "created_at": fmt(created),
            "updated_at": fmt(filled),
        })
    return docs


def history_deposits(volume: Volume, start: datetime, rng: random.Random, n: int) -> list[dict]:
    span = volume.history_days * 86_400
    docs = []
    for _ in range(n):
        created = start + timedelta(seconds=rng.uniform(0, span))
        docs.append({
            "deposit_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "investor": investor_doc(rng.randint(1, volume.investors)),
            "amount": round(rng.choice((100, 200, 500, 1000, 2500, 5000)) * rng.uniform(0.9, 1.1), 2),
            "created_at": fmt(created),
            "updated_at": fmt(created),
        })
    return docs


def load_history(es: httpx.Client, volume: Volume, seed: int = 7, workers: int = 4) -> dict[str, int]:
    """Resets the indices and loads the full history. Returns documents written per index."""
    reset_indices(es)
    today = utcnow().date()
    end = today - timedelta(days=1)
    start = datetime.combine(end - timedelta(days=volume.history_days - 1), datetime.min.time())
    prices = fund_price_series(volume, end, seed)
    written = {}

    price_docs = [{
        "price_id": f"{fund_id}-{day.isoformat()}", "fund": fund_doc(fund_id), "price_date": day.isoformat(),
        "price": price, "updated_at": fmt(datetime.combine(day, datetime.min.time()) + timedelta(hours=18)),
    } for (fund_id, day), price in prices.items()]
    written["fund_prices"] = sum(bulk(es, "fund_prices", price_docs[i:i + BULK_DOCS])
                                 for i in range(0, len(price_docs), BULK_DOCS))

    def chunks(total: int):
        for i, offset in enumerate(range(0, total, BULK_DOCS)):
            yield i, min(BULK_DOCS, total - offset)

    def write(index: str, make, i: int, n: int) -> int:
        rng = random.Random(f"{seed}-{index}-{i}")
        with httpx.Client(base_url=str(es.base_url), timeout=120) as client:
            return bulk(client, index, make(rng, n))

    launch = launch_orders(volume, prices, start)
    written["orders"] = bulk(es, "orders", launch)

    with ThreadPoolExecutor(workers) as pool:
        written["deposits"] = sum(pool.map(
            lambda c: write("deposits", lambda r, n: history_deposits(volume, start, r, n), *c),
            chunks(volume.deposits)))
        written["orders"] += sum(pool.map(
            lambda c: write("orders", lambda r, n: history_orders(volume, prices, start, r, n), *c),
            chunks(volume.orders - len(launch))))

    for index in INDICES:
        es.post(f"/{index}/_refresh").raise_for_status()
    return written


# --- live --------------------------------------------------------------------

def run_live(es: httpx.Client, volume: Volume, seconds: float, seed: int = 11,
             settle_after: tuple[int, int] = (20, 150)) -> dict[str, int]:
    """For `seconds`, writes about `live_orders_per_second` new pending Orders each second
    and later moves each one to filled or cancelled. Returns counts of inserts and updates."""
    rng = random.Random(seed)
    funds = fund_ids(volume)
    pending: list[tuple[float, dict]] = []  # (due time, order)
    inserted = updated = 0
    stop = time.monotonic() + seconds
    while time.monotonic() < stop:
        tick = time.monotonic()
        now = utcnow()
        new = []
        for _ in range(int(volume.live_orders_per_second)):
            units = round(rng.uniform(1, 500), 4)
            order = {
                "order_id": str(uuid.UUID(int=rng.getrandbits(128))),
                "investor": investor_doc(rng.randint(1, volume.investors)),
                "fund": fund_doc(rng.choice(funds)),
                "side": rng.choices(("buy", "sell"), weights=(0.65, 0.35))[0],
                "units": units,
                "amount": round(units * rng.uniform(0.9, 2.5), 2),
                "status": "pending",
                "status_history": [{"status": "pending", "at": fmt(now)}],
                "created_at": fmt(now),
                "updated_at": fmt(now),
            }
            new.append(order)
            pending.append((tick + rng.uniform(*settle_after), order))
        due = [o for t, o in pending if t <= tick]
        pending = [(t, o) for t, o in pending if t > tick]
        for order in due:
            order["status"] = rng.choices(("filled", "cancelled"), weights=(0.9, 0.1))[0]
            order["updated_at"] = fmt(now)
            order["status_history"].append({"status": order["status"], "at": fmt(now)})
        if new or due:
            bulk(es, "orders", new + due)
        inserted += len(new)
        updated += len(due)
        time.sleep(max(0.0, 1.0 - (time.monotonic() - tick)))
    return {"inserted": inserted, "updated": updated, "still_pending": len(pending)}
