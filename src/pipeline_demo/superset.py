"""Connects the optional Superset to StarRocks and builds its starting dashboard.

Safe to run again: everything is looked up by name before it is created.
Run it with `make superset` once Superset is healthy.
"""

from __future__ import annotations

import json
import os

import httpx

URL = os.environ.get("SUPERSET_URL", "http://127.0.0.1:8088")
USER, PASSWORD = "admin", os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
DATABASE = "StarRocks (demo)"
# Superset reaches StarRocks on the Compose network.
SQLALCHEMY_URI = "starrocks://root:@starrocks:9030/default_catalog.platform"
DASHBOARD = "Pipeline demo: Benchmark questions"

# The two Benchmark questions, as Superset datasets over StarRocks.
DATASETS = {
    "aum_per_fund_per_day": """
WITH daily AS (
    SELECT fund_id, DATE(created_at) AS d,
           SUM(CASE WHEN side = 'buy' THEN units ELSE -units END) AS net_units
    FROM orders WHERE status = 'filled'
    GROUP BY fund_id, DATE(created_at)
)
SELECT p.fund_id, CAST(p.price_date AS DATETIME) AS day,
       SUM(COALESCE(d.net_units, 0)) OVER (PARTITION BY p.fund_id ORDER BY p.price_date
                                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) * p.price AS aum
FROM fund_prices p
LEFT JOIN daily d ON d.fund_id = p.fund_id AND d.d = p.price_date
""",
    "order_volume_per_fund_per_hour": """
SELECT fund_id, date_trunc('hour', created_at) AS hour, COUNT(*) AS orders, SUM(amount) AS value
FROM orders
WHERE created_at >= (SELECT MAX(created_at) FROM orders) - INTERVAL 30 DAY
GROUP BY fund_id, date_trunc('hour', created_at)
""",
}

CHARTS = [
    ("Assets under management per Fund per day", "aum_per_fund_per_day", "echarts_timeseries_line", "day", "SUM(aum)", "P1D"),
    ("Order volume per Fund per hour, last 30 days", "order_volume_per_fund_per_hour", "echarts_timeseries_bar", "hour", "SUM(orders)", "PT1H"),
]


def client() -> httpx.Client:
    c = httpx.Client(base_url=URL, timeout=60)
    token = c.post("/api/v1/security/login",
                   json={"username": USER, "password": PASSWORD, "provider": "db", "refresh": False}).raise_for_status().json()["access_token"]
    c.headers["Authorization"] = f"Bearer {token}"
    c.headers["X-CSRFToken"] = c.get("/api/v1/security/csrf_token/").raise_for_status().json()["result"]
    c.headers["Referer"] = URL
    return c


def find(c: httpx.Client, resource: str, column: str, value: str) -> int | None:
    q = json.dumps({"filters": [{"col": column, "opr": "eq", "value": value}]})
    rows = c.get(f"/api/v1/{resource}/", params={"q": q}).raise_for_status().json()["result"]
    return rows[0]["id"] if rows else None


def ensure(c: httpx.Client, resource: str, column: str, value: str, body: dict) -> int:
    found = find(c, resource, column, value)
    if found:
        return found
    r = c.post(f"/api/v1/{resource}/", json=body)
    if r.status_code >= 400:
        raise SystemExit(f"Superset refused {resource} {value!r}: {r.status_code} {r.text[:400]}")
    return r.json()["id"]


def main() -> None:
    c = client()
    db = ensure(c, "database", "database_name", DATABASE,
                {"database_name": DATABASE, "sqlalchemy_uri": SQLALCHEMY_URI, "expose_in_sqllab": True})
    datasets = {name: ensure(c, "dataset", "table_name", name,
                             {"database": db, "schema": "platform", "table_name": name, "sql": sql.strip()})
                for name, sql in DATASETS.items()}
    dash = ensure(c, "dashboard", "dashboard_title", DASHBOARD, {"dashboard_title": DASHBOARD, "published": True})
    for title, dataset, viz, x_axis, metric, grain in CHARTS:
        params = {
            "datasource": f"{datasets[dataset]}__table", "viz_type": viz,
            "x_axis": x_axis, "time_grain_sqla": grain,
            "metrics": [{"expressionType": "SQL", "sqlExpression": metric, "label": metric}],
            "groupby": ["fund_id"], "adhoc_filters": [], "row_limit": 50000,
            "rich_tooltip": True, "show_legend": True,
        }
        ensure(c, "chart", "slice_name", title, {
            "slice_name": title, "viz_type": viz, "datasource_id": datasets[dataset],
            "datasource_type": "table", "params": json.dumps(params), "dashboards": [dash],
        })
    print(f"Superset is ready: {URL}/superset/dashboard/{dash}/ (user {USER}, password {PASSWORD})")


if __name__ == "__main__":
    main()
