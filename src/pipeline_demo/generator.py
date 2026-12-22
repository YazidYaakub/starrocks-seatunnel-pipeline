"""Writes the fictional investment platform into Elasticsearch.

Ticket 01 only needs a handful of Orders. Deposits, Fund prices and the
ADR 0006 history volume arrive in ticket 04.
"""

from __future__ import annotations

import json
import random
import uuid
from datetime import datetime, timedelta

import httpx

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
ES_DATE_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSS"

FUNDS = [f"F{n:02d}" for n in range(1, 11)]
ORDER_STATUSES = ("pending", "filled", "cancelled")

ORDERS_MAPPING = {
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "order_id": {"type": "keyword"},
            "investor_id": {"type": "keyword"},
            "fund_id": {"type": "keyword"},
            "side": {"type": "keyword"},
            "units": {"type": "double"},
            "amount": {"type": "double"},
            "status": {"type": "keyword"},
            "created_at": {"type": "date", "format": ES_DATE_FORMAT},
            "updated_at": {"type": "date", "format": ES_DATE_FORMAT},
        },
    }
}


def fmt(ts: datetime) -> str:
    return ts.strftime(TIMESTAMP_FORMAT)


def make_order(rng: random.Random, created_at: datetime) -> dict:
    side = rng.choice(("buy", "sell"))
    units = round(rng.uniform(1, 500), 4)
    price = round(rng.uniform(0.8, 3.5), 4)
    status = rng.choices(ORDER_STATUSES, weights=(0.2, 0.7, 0.1))[0]
    updated_at = created_at if status == "pending" else created_at + timedelta(seconds=rng.randint(5, 600))
    return {
        "order_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "investor_id": f"I{rng.randint(1, 50_000):05d}",
        "fund_id": rng.choice(FUNDS),
        "side": side,
        "units": units,
        "amount": round(units * price, 2),
        "status": status,
        "created_at": fmt(created_at),
        "updated_at": fmt(updated_at),
    }


def reset_orders_index(es: httpx.Client) -> None:
    es.delete("/orders", params={"ignore_unavailable": "true"}).raise_for_status()
    es.put("/orders", json=ORDERS_MAPPING).raise_for_status()


def write_orders(es: httpx.Client, count: int, seed: int = 7, now: datetime | None = None) -> int:
    """Index `count` Orders spread over the last hour. Returns how many Elasticsearch accepted."""
    rng = random.Random(seed)
    now = now or datetime.now()
    lines: list[str] = []
    for _ in range(count):
        order = make_order(rng, now - timedelta(seconds=rng.randint(600, 3600)))
        lines.append(json.dumps({"index": {"_index": "orders", "_id": order["order_id"]}}))
        lines.append(json.dumps(order))
    resp = es.post(
        "/_bulk",
        params={"refresh": "wait_for"},
        content="\n".join(lines) + "\n",
        headers={"Content-Type": "application/x-ndjson"},
    )
    resp.raise_for_status()
    body = resp.json()
    if body.get("errors"):
        first = next(i for i in body["items"] if i["index"].get("error"))
        raise RuntimeError(f"Elasticsearch rejected Orders: {first['index']['error']}")
    return len(body["items"])
