"""The flat tables both pipelines produce from nested documents (ADR 0010).

The Legacy pipeline builds these rows in Python before loading Postgres; the
Modern pipeline builds the same tables in the Silver layer with dbt. Nested
objects become prefixed columns and the Status history array becomes the
`order_status_history` child table, one row per entry, numbered from 1.
"""

from __future__ import annotations

# Columns of every flat table, in table order; the first is the key (the child
# table's key is order_id and seq).
COLUMNS = {
    "orders": ["order_id", "investor_id", "investor_country", "investor_risk_profile", "fund_id", "fund_name",
               "fund_currency", "side", "units", "amount", "status", "created_at", "updated_at"],
    "order_status_history": ["order_id", "seq", "status", "at"],
    "deposits": ["deposit_id", "investor_id", "investor_country", "investor_risk_profile", "amount",
                 "created_at", "updated_at"],
    "fund_prices": ["price_id", "fund_id", "fund_name", "fund_currency", "price_date", "price", "updated_at"],
}
KEYS = {"orders": ("order_id",), "order_status_history": ("order_id", "seq"),
        "deposits": ("deposit_id",), "fund_prices": ("price_id",)}
TIMESTAMPS = {"created_at", "updated_at", "at"}


def _prefixed(obj: dict, prefix: str) -> dict:
    return {(k if k == f"{prefix}_id" else f"{prefix}_{k}"): v for k, v in obj.items()}


def flatten(index: str, doc: dict) -> tuple[dict, list[dict]]:
    """One document as its flat row, plus its child rows (Orders only)."""
    row = {k: v for k, v in doc.items() if k not in ("investor", "fund", "status_history")}
    for nested in ("investor", "fund"):
        if nested in doc:
            row.update(_prefixed(doc[nested], nested))
    children = [{"order_id": doc["order_id"], "seq": n, "status": e["status"], "at": e["at"]}
                for n, e in enumerate(doc.get("status_history") or [], start=1)]
    return {c: row[c] for c in COLUMNS[index]}, children
