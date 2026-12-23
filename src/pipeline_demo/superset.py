"""Superset on the Gold layer: builds its dashboard, times its charts and saves
one image of it (ADR 0010).

Superset starts with the stack. Every Run calls `build()` once Gold exists and,
after the Benchmark, `measure()`. Everything is looked up by name before it is
created, so both are safe to run again; `python -m pipeline_demo.superset`
builds the dashboard by hand.
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timedelta
from pathlib import Path

import httpx

URL = os.environ.get("SUPERSET_URL", "http://127.0.0.1:8088")
USER, PASSWORD = "admin", os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
DATABASE = "StarRocks Gold"
# Superset reaches StarRocks on the Compose network.
SQLALCHEMY_URI = "starrocks://root:@starrocks:9030/default_catalog.gold"
DASHBOARD = "Benchmark questions on the Gold layer"
RUNS = 5

# One chart per Benchmark question, each on the Gold view that answers it:
# (question id, title, Gold view, chart type, time column, metric, time grain)
CHARTS = [
    ("aum_per_fund_per_day", "Assets under management per Fund per day", "aum_per_fund_per_day",
     "echarts_timeseries_line", "price_date", "SUM(aum)", "P1D"),
    ("order_volume_per_fund_per_hour_30d", "Order volume per Fund per hour, last 30 days",
     "order_volume_per_fund_per_hour", "echarts_timeseries_bar", "hour", "SUM(orders)", "PT1H"),
]


def client() -> httpx.Client:
    c = httpx.Client(base_url=URL, timeout=120)
    token = c.post("/api/v1/security/login",
                   json={"username": USER, "password": PASSWORD, "provider": "db", "refresh": False}
                   ).raise_for_status().json()["access_token"]
    c.headers["Authorization"] = f"Bearer {token}"
    c.headers["X-CSRFToken"] = c.get("/api/v1/security/csrf_token/").raise_for_status().json()["result"]
    c.headers["Referer"] = URL
    return c


def wait_until_ready(timeout_s: int = 600) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{URL}/health", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(5)
    raise TimeoutError(f"Superset not ready after {timeout_s}s")


def find(c: httpx.Client, resource: str, filters: dict) -> int | None:
    q = json.dumps({"filters": [{"col": k, "opr": "eq", "value": v} for k, v in filters.items()]})
    rows = c.get(f"/api/v1/{resource}/", params={"q": q}).raise_for_status().json()["result"]
    return rows[0]["id"] if rows else None


def ensure(c: httpx.Client, resource: str, filters: dict, body: dict) -> int:
    found = find(c, resource, filters)
    if found:
        return found
    r = c.post(f"/api/v1/{resource}/", json=body)
    if r.status_code >= 400:
        raise RuntimeError(f"Superset refused {resource} {filters}: {r.status_code} {r.text[:400]}")
    return r.json()["id"]


def time_range(reference: datetime) -> str:
    """The Benchmark's 30 days of whole hours before the reference time."""
    end = reference.replace(minute=0, second=0, microsecond=0)
    return f"{(end - timedelta(days=30)).isoformat()} : {end.isoformat()}"


def form_data(dataset: int, viz: str, x_axis: str, metric: str, grain: str, window: str | None) -> dict:
    return {
        "datasource": f"{dataset}__table", "viz_type": viz,
        "x_axis": x_axis, "time_grain_sqla": grain,
        "metrics": [{"expressionType": "SQL", "sqlExpression": metric, "label": metric}],
        "groupby": ["fund_id"], "row_limit": 50000, "rich_tooltip": True, "show_legend": True,
        "adhoc_filters": [] if window is None else [{
            "expressionType": "SIMPLE", "subject": x_axis, "operator": "TEMPORAL_RANGE",
            "comparator": window, "clause": "WHERE"}],
    }


def query_context(dataset: int, fd: dict) -> dict:
    """What the dashboard asks Superset for when it draws the chart, with the
    cache bypassed (force) so every request reaches StarRocks."""
    return {
        "datasource": {"id": dataset, "type": "table"}, "force": True,
        "form_data": fd, "result_format": "json", "result_type": "full",
        "queries": [{
            "columns": [{"columnType": "BASE_AXIS", "sqlExpression": fd["x_axis"], "label": fd["x_axis"],
                         "expressionType": "SQL", "timeGrain": fd["time_grain_sqla"]}, "fund_id"],
            "metrics": fd["metrics"], "filters": [
                {"col": f["subject"], "op": f["operator"], "val": f["comparator"]} for f in fd["adhoc_filters"]],
            "orderby": [[fd["metrics"][0], False]], "row_limit": fd["row_limit"],
            "series_columns": ["fund_id"],
            "post_processing": [{"operation": "pivot", "options": {
                "index": [fd["x_axis"]], "columns": ["fund_id"],
                "aggregates": {fd["metrics"][0]["label"]: {"operator": "mean"}}, "drop_missing_columns": False}},
                {"operation": "flatten"}],
        }],
    }


def build(reference: datetime) -> dict:
    """Connects Superset to the Gold layer and builds the dashboard. Returns the
    ids the measurement needs."""
    c = client()
    db = ensure(c, "database", {"database_name": DATABASE},
                {"database_name": DATABASE, "sqlalchemy_uri": SQLALCHEMY_URI, "expose_in_sqllab": True})
    dash = ensure(c, "dashboard", {"dashboard_title": DASHBOARD}, {"dashboard_title": DASHBOARD, "published": True})
    charts = []
    for qid, title, view, viz, x_axis, metric, grain in CHARTS:
        # A SQL dataset reading the Gold view as is: Superset's StarRocks dialect
        # lists no columns for a materialized view taken as a plain table.
        dataset = ensure(c, "dataset", {"table_name": f"gold_{view}"},
                         {"database": db, "schema": "gold", "table_name": f"gold_{view}",
                          "sql": f"SELECT * FROM gold.{view}"})
        # the time column must be marked temporal for a time-series chart
        cols = c.get(f"/api/v1/dataset/{dataset}").raise_for_status().json()["result"]["columns"]
        if not any(col["column_name"] == x_axis and col["is_dttm"] for col in cols):
            body = {"columns": [{"id": col["id"], "column_name": col["column_name"],
                                 "is_dttm": col["is_dttm"] or col["column_name"] == x_axis} for col in cols]}
            c.put(f"/api/v1/dataset/{dataset}", json=body).raise_for_status()
        window = time_range(reference) if qid.endswith("_30d") else None
        fd = form_data(dataset, viz, x_axis, metric, grain, window)
        qc = query_context(dataset, fd)
        body = {"slice_name": title, "viz_type": viz, "datasource_id": dataset, "datasource_type": "table",
                "params": json.dumps(fd), "query_context": json.dumps(qc), "dashboards": [dash]}
        chart = find(c, "chart", {"slice_name": title})
        if chart:
            c.put(f"/api/v1/chart/{chart}", json=body).raise_for_status()
        else:
            chart = ensure(c, "chart", {"slice_name": title}, body)
        charts.append({"id": qid, "title": title, "chart": chart, "query_context": qc})
    return {"dashboard": dash, "charts": charts}


def measure(built: dict, image: Path) -> dict:
    """Times each chart's data request through Superset's API with the cache
    off (one warm-up, then RUNS timed requests) and saves one dashboard image."""
    c = client()
    charts = []
    for ch in built["charts"]:
        def request():
            r = c.post("/api/v1/chart/data", json=ch["query_context"])
            r.raise_for_status()
            return r.json()["result"][0]
        first = request()
        ms = []
        for _ in range(RUNS):
            t = time.perf_counter()
            request()
            ms.append(round((time.perf_counter() - t) * 1000, 1))
        charts.append({"id": ch["id"], "title": ch["title"], "rows": first.get("rowcount"),
                       "ms": ms, "median_ms": statistics.median(ms)})
    screenshot(built["dashboard"], image)
    return {"tool": "Superset", "store": "StarRocks Gold", "timed_runs": RUNS, "cache": "off (force)",
            "note": "Wall time of each chart's data request through Superset's API, as the dashboard makes it.",
            "charts": charts, "image": image.name}


def screenshot(dashboard: int, image: Path) -> None:
    """One image of the dashboard, drawn by a headless browser logged in as the demo admin."""
    from playwright.sync_api import Error, sync_playwright

    def shoot(p):
        browser = p.chromium.launch()
        try:
            page = browser.new_page(viewport={"width": 1280, "height": 900})
            page.goto(f"{URL}/login/")
            page.fill("input#username, input[name=username]", USER)
            page.fill("input#password, input[name=password]", PASSWORD)
            page.press("input#password, input[name=password]", "Enter")
            page.wait_for_url(lambda u: "/login" not in u, timeout=60_000)
            page.goto(f"{URL}/superset/dashboard/{dashboard}/?standalone=1")
            page.wait_for_selector(".chart-container canvas, .chart-container svg", timeout=120_000)
            page.wait_for_load_state("networkidle", timeout=120_000)
            page.wait_for_timeout(2000)  # let the chart animation finish
            image.parent.mkdir(parents=True, exist_ok=True)
            # crop to the dashboard title and its charts
            box = page.evaluate("""() => {
                const els = [...document.querySelectorAll('.dashboard-component-chart-holder')];
                const r = els.map((e) => e.getBoundingClientRect());
                return { right: Math.max(...r.map((b) => b.right)), bottom: Math.max(...r.map((b) => b.bottom)) };
            }""")
            clip = {"x": 0, "y": 0, "width": min(1280, box["right"] + 24), "height": box["bottom"] + 24}
            page.screenshot(path=str(image), type="jpeg", quality=80, clip=clip)
        finally:
            browser.close()

    with sync_playwright() as p:
        try:
            shoot(p)
            return
        except Error as exc:
            if "playwright install" not in str(exc):
                raise
    # first time on this machine: fetch the browser, then try again
    subprocess.run(["playwright", "install", "--with-deps", "chromium"], check=True)
    with sync_playwright() as p:
        shoot(p)


if __name__ == "__main__":
    from pipeline_demo.generator import utcnow

    built = build(utcnow())
    print(f"Superset is ready: {URL}/superset/dashboard/{built['dashboard']}/ (user {USER}, password {PASSWORD})")
