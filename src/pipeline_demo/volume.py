"""The one place data volume is set (ADR 0006).

PUBLISHED was fixed before any timing was taken. Changing it needs a new ADR
and fresh Recordings; the checker rejects a published Recording that differs.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Volume:
    funds: int
    history_days: int
    orders: int
    deposits: int
    investors: int
    live_orders_per_second: float

    def as_dict(self) -> dict:
        return asdict(self)


PUBLISHED = Volume(
    funds=10,
    history_days=730,
    orders=3_000_000,
    deposits=300_000,
    investors=50_000,
    live_orders_per_second=20,
)

TEST = Volume(
    funds=10,
    history_days=60,
    orders=20_000,
    deposits=2_000,
    investors=2_000,
    live_orders_per_second=20,
)

VOLUMES = {"published": PUBLISHED, "test": TEST}
