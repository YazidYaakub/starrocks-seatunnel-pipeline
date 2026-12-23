"""The Legacy pipeline (ADR 0009): one scheduled job per index.

Each run reads the documents whose last-updated time is strictly after that
index's Last-copied time, flattens them (nested objects into columns, Status
history into its child table, ADR 0010), upserts them into Postgres by ID, and
saves the newest last-updated time it copied, all in one transaction. There is
no Overlap window.

    python -m pipeline_demo.legacy            # run the schedule (like cron)
    python -m pipeline_demo.legacy orders     # one run of one index
"""

from __future__ import annotations

import os
import sys
import threading
import time
from datetime import datetime

import httpx
import psycopg

from pipeline_demo import flat
from pipeline_demo.generator import ES_TIMESTAMP_FORMAT, TIMESTAMP_FORMAT, utcnow

SCHEDULE_MINUTES = {"orders": 5, "deposits": 15, "fund_prices": 15}
PAGE = 5000
ES_URL = os.environ.get("ES_URL", "http://localhost:9200")
POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://airflow:airflow@localhost:5432/legacy")


def connect() -> psycopg.Connection:
    return psycopg.connect(POSTGRES_DSN)


def search_pages(es: httpx.Client, index: str, after: datetime | None):
    """Yields pages of _source documents updated after `after`, oldest first."""
    pit = es.post(f"/{index}/_pit", params={"keep_alive": "5m"}).raise_for_status().json()["id"]
    query = ({"range": {"updated_at": {"gt": after.strftime(TIMESTAMP_FORMAT), "format": ES_TIMESTAMP_FORMAT}}}
             if after else {"match_all": {}})
    search_after = None
    try:
        while True:
            body = {"size": PAGE, "query": query, "pit": {"id": pit, "keep_alive": "5m"},
                    # Sort on the date alone: the point in time adds its own tiebreaker, and a
                    # second sort field disables Elasticsearch's date-sort shortcut (8x slower).
                    "sort": [{"updated_at": "asc"}], "track_total_hits": False}
            if search_after:
                body["search_after"] = search_after
            resp = es.post("/_search", json=body).raise_for_status().json()
            hits = resp["hits"]["hits"]
            if not hits:
                return
            pit, search_after = resp.get("pit_id", pit), hits[-1]["sort"]
            yield [h["_source"] for h in hits]
    finally:
        es.request("DELETE", "/_pit", json={"id": pit})


def copy_index(index: str) -> dict:
    """One Legacy run for one index. Returns the run row."""
    columns = flat.COLUMNS[index]
    key = flat.KEYS[index][0]
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c != key)
    history = flat.COLUMNS["order_status_history"]
    started = utcnow()
    with connect() as conn, httpx.Client(base_url=ES_URL, timeout=120) as es:
        with conn.cursor() as cur:
            cur.execute("SELECT last_copied FROM last_copied WHERE index_name = %s", (index,))
            row = cur.fetchone()
            before = row[0] if row else None
            cur.execute("INSERT INTO runs (index_name, started_at, last_copied_before, outcome) "
                        "VALUES (%s, %s, %s, 'running') RETURNING run_id", (index, started, before))
            run_id = cur.fetchone()[0]
        conn.commit()
        copied, newest = 0, before
        try:
            with conn.cursor() as cur:
                cur.execute(f"CREATE TEMP TABLE staging (LIKE {index}) ON COMMIT DROP")
                if index == "orders":
                    cur.execute("CREATE TEMP TABLE staging_history (LIKE order_status_history) ON COMMIT DROP")
                for page in search_pages(es, index, before):
                    rows = [flat.flatten(index, doc) for doc in page]
                    cur.execute("TRUNCATE staging")
                    with cur.copy(f"COPY staging ({', '.join(columns)}) FROM STDIN") as cp:
                        for row, _ in rows:
                            cp.write_row([row[c] for c in columns])
                    # without statistics on the staging table Postgres scans the
                    # whole child table for every page below
                    cur.execute("ANALYZE staging")
                    cur.execute(f"INSERT INTO {index} SELECT * FROM staging "
                                f"ON CONFLICT ({key}) DO UPDATE SET {updates}")
                    if index == "orders":
                        # a copied Order's Status history replaces its earlier rows as a whole
                        cur.execute("TRUNCATE staging_history")
                        with cur.copy(f"COPY staging_history ({', '.join(history)}) FROM STDIN") as cp:
                            for _, children in rows:
                                for child in children:
                                    cp.write_row([child[c] for c in history])
                        cur.execute("DELETE FROM order_status_history h USING staging s WHERE h.order_id = s.order_id")
                        cur.execute("INSERT INTO order_status_history SELECT * FROM staging_history")
                    copied += len(page)
                    newest = max(newest or datetime.min, datetime.strptime(page[-1]["updated_at"], TIMESTAMP_FORMAT))
                if newest is not None and newest != before:
                    cur.execute("INSERT INTO last_copied VALUES (%s, %s) ON CONFLICT (index_name) "
                                "DO UPDATE SET last_copied = EXCLUDED.last_copied", (index, newest))
                cur.execute("UPDATE runs SET finished_at = %s, last_copied_after = %s, documents_copied = %s, "
                            "outcome = 'succeeded' WHERE run_id = %s", (utcnow(), newest, copied, run_id))
            conn.commit()
        except Exception as exc:
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute("UPDATE runs SET finished_at = %s, last_copied_after = %s, outcome = 'failed', "
                            "note = %s WHERE run_id = %s",
                            (utcnow(), before, f"{type(exc).__name__}: {exc}"[:1000], run_id))
            conn.commit()
            raise
    return {"index": index, "copied": copied, "last_copied": newest}


def _every(index: str, minutes: int, stop: threading.Event) -> None:
    """Fires at wall-clock multiples of `minutes`, like a cron line. A run that
    overruns its slot is not doubled up; the next run waits for the next slot."""
    while not stop.is_set():
        now = time.time()
        slot = minutes * 60
        stop.wait(slot - now % slot)
        if stop.is_set():
            return
        try:
            result = copy_index(index)
            print(f"{utcnow():%H:%M:%S} {index}: copied {result['copied']}", flush=True)
        except Exception as exc:
            print(f"{utcnow():%H:%M:%S} {index}: FAILED {exc}", flush=True)


def main(argv: list[str]) -> int:
    if argv:
        for index in argv:
            print(copy_index(index))
        return 0
    stop = threading.Event()
    threads = [threading.Thread(target=_every, args=(i, m, stop), daemon=True) for i, m in SCHEDULE_MINUTES.items()]
    for t in threads:
        t.start()
    print(f"Legacy schedule started: {SCHEDULE_MINUTES}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        stop.set()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
