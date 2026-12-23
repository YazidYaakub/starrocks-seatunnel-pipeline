"""Metabase on Postgres, the Legacy side's dashboard tool: sets it up, builds
its dashboard, times its charts and saves one image of it (ADR 0010).

As in the original setup, Metabase queries the Legacy reporting database
directly; there is no summary layer, so each chart runs its Benchmark question
as SQL on Postgres. Every Run calls `build()` and, after the Benchmark,
`measure()`; both are safe to run again.
"""

from __future__ import annotations

import os
import statistics
import time
from datetime import datetime, timedelta
from pathlib import Path

import httpx

from pipeline_demo import benchmark

URL = os.environ.get("METABASE_URL", "http://127.0.0.1:3000")
EMAIL, PASSWORD = "admin@example.com", os.environ.get("METABASE_ADMIN_PASSWORD", "demo-only-Metabase-1")
DATABASE = "Postgres (Legacy)"
# Metabase reaches Postgres on the Compose network.
DETAILS = {"host": "postgres", "port": 5432, "dbname": "legacy", "user": "airflow", "password": "airflow"}
DASHBOARD = "Benchmark questions on Postgres"
RUNS = 5

# (question id, title, chart type, x column, metric column)
CHARTS = [
    ("aum_per_fund_per_day", "Assets under management per Fund per day", "line", "price_date", "aum"),
    ("order_volume_per_fund_per_hour_30d", "Order volume per Fund per hour, last 30 days", "bar", "hour", "orders"),
]


def wait_until_ready(timeout_s: int = 600) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{URL}/api/health", timeout=5).json().get("status") == "ok":
                return
        except (httpx.HTTPError, ValueError):
            pass
        time.sleep(5)
    raise TimeoutError(f"Metabase not ready after {timeout_s}s")


def client() -> httpx.Client:
    """A logged-in API client; on a fresh Metabase, completes its setup first."""
    c = httpx.Client(base_url=URL, timeout=300)
    token = c.get("/api/session/properties").raise_for_status().json().get("setup-token")
    if token:
        r = c.post("/api/setup", json={
            "token": token, "prefs": {"site_name": "Pipeline demo", "allow_tracking": False},
            "user": {"email": EMAIL, "password": PASSWORD, "first_name": "Demo", "last_name": "Admin"}})
        if r.status_code >= 400 and "already" not in r.text.lower():
            raise RuntimeError(f"Metabase setup failed: {r.status_code} {r.text[:300]}")
    session = c.post("/api/session", json={"username": EMAIL, "password": PASSWORD}).raise_for_status().json()["id"]
    c.headers["X-Metabase-Session"] = session
    return c


def by_name(items: list[dict], name: str) -> dict | None:
    return next((i for i in items if i.get("name") == name), None)


def question_sql(qid: str, reference: datetime) -> str:
    """The Benchmark question as the Run asks it of Postgres, with the 30-day
    window written in (whole hours before the reference time)."""
    sql = dict((k, v[1]) for k, v in benchmark.QUESTIONS.items())[qid].strip()
    end = reference.replace(minute=0, second=0, microsecond=0)
    return sql % {"start": f"'{end - timedelta(days=30)}'", "end": f"'{end}'"} if "%(start)s" in sql else sql


def build(reference: datetime) -> dict:
    c = client()
    dbs = c.get("/api/database").raise_for_status().json()["data"]
    db = by_name(dbs, DATABASE)
    db_id = db["id"] if db else c.post("/api/database", json={
        "engine": "postgres", "name": DATABASE, "details": DETAILS}).raise_for_status().json()["id"]

    cards = c.get("/api/card").raise_for_status().json()
    charts = []
    for qid, title, display, x, metric in CHARTS:
        body = {"name": title, "display": display, "type": "question",
                "dataset_query": {"type": "native", "database": db_id,
                                  "native": {"query": question_sql(qid, reference)}},
                "visualization_settings": {"graph.dimensions": [x, "fund_id"], "graph.metrics": [metric],
                                           "stackable.stack_type": "stacked" if display == "bar" else None}}
        card = by_name(cards, title)
        if card:
            c.put(f"/api/card/{card['id']}", json=body).raise_for_status()
            card_id = card["id"]
        else:
            card_id = c.post("/api/card", json=body).raise_for_status().json()["id"]
        charts.append({"id": qid, "title": title, "card": card_id})

    dash = by_name(c.get("/api/dashboard").raise_for_status().json(), DASHBOARD)
    dash_id = dash["id"] if dash else c.post("/api/dashboard", json={"name": DASHBOARD}).raise_for_status().json()["id"]
    layout = [{"id": -(i + 1), "card_id": ch["card"], "row": 0, "col": i * 12, "size_x": 12, "size_y": 8}
              for i, ch in enumerate(charts)]
    dashcards = c.put(f"/api/dashboard/{dash_id}", json={"dashcards": layout}).raise_for_status().json()["dashcards"]
    for ch in charts:
        ch["dashcard"] = next(d["id"] for d in dashcards if d["card_id"] == ch["card"])
    return {"dashboard": dash_id, "charts": charts}


def measure(built: dict, image: Path) -> dict:
    """Times each chart's query as the dashboard runs it, cache ignored (one
    warm-up, then RUNS timed requests), and saves one dashboard image."""
    c = client()
    charts = []
    for ch in built["charts"]:
        path = f"/api/dashboard/{built['dashboard']}/dashcard/{ch['dashcard']}/card/{ch['card']}/query"

        def request():
            r = c.post(path, json={"parameters": [], "ignore_cache": True})
            r.raise_for_status()
            body = r.json()
            if body.get("status") != "completed":
                raise RuntimeError(f"Metabase query for {ch['id']} did not complete: {str(body.get('error'))[:300]}")
            return body
        first = request()
        ms = []
        for _ in range(RUNS):
            t = time.perf_counter()
            request()
            ms.append(round((time.perf_counter() - t) * 1000, 1))
        charts.append({"id": ch["id"], "title": ch["title"], "rows": first.get("row_count"),
                       "ms": ms, "median_ms": statistics.median(ms)})
    screenshot(c.headers["X-Metabase-Session"], built["dashboard"], image)
    return {"tool": "Metabase", "store": "Postgres", "timed_runs": RUNS, "cache": "off (ignore_cache)",
            "note": "Wall time of each chart's query through Metabase's API, as the dashboard runs it.",
            "charts": charts, "image": image.name}


def screenshot(session: str, dashboard: int, image: Path) -> None:
    """One image of the dashboard, drawn by a headless browser using the API session."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch()
        try:
            ctx = browser.new_context(viewport={"width": 1280, "height": 900})
            ctx.add_cookies([{"name": "metabase.SESSION", "value": session, "url": URL}])
            page = ctx.new_page()
            page.goto(f"{URL}/dashboard/{dashboard}")
            page.wait_for_selector("[data-testid='dashcard'] svg, [data-testid='dashcard'] canvas", timeout=120_000)
            page.wait_for_load_state("networkidle", timeout=120_000)
            page.wait_for_timeout(2000)
            # crop to the dashboard title and its charts, leaving out Metabase's sidebar
            box = page.evaluate("""(title) => {
                const r = [...document.querySelectorAll("[data-testid='dashcard']")].map((e) => e.getBoundingClientRect());
                const heading = [...document.querySelectorAll("h1, h2, [data-testid='dashboard-name-heading']")]
                    .find((e) => (e.textContent || e.value || "").includes(title) || e.value === title);
                const top = heading ? heading.getBoundingClientRect().top : Math.min(...r.map((b) => b.top));
                return { left: Math.min(...r.map((b) => b.left)), top,
                         right: Math.max(...r.map((b) => b.right)), bottom: Math.max(...r.map((b) => b.bottom)) };
            }""", DASHBOARD)
            x, y = max(0, box["left"] - 16), max(0, box["top"] - 16)
            image.parent.mkdir(parents=True, exist_ok=True)
            page.screenshot(path=str(image), type="jpeg", quality=80,
                            clip={"x": x, "y": y, "width": min(1280, box["right"] + 16) - x, "height": box["bottom"] + 16 - y})
        finally:
            browser.close()


if __name__ == "__main__":
    from pipeline_demo.generator import utcnow

    wait_until_ready()
    built = build(utcnow())
    print(f"Metabase is ready: {URL}/dashboard/{built['dashboard']} (user {EMAIL}, password {PASSWORD})")
