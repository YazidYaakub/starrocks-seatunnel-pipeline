# StarRocks + SeaTunnel: rebuilding a slow analytics pipeline

At a fintech, Orders, Deposits and Fund prices lived in Elasticsearch. A Python cron job copied them into a row-store database for reporting, and analytics on it were slow. I moved the pipeline to SeaTunnel Batches, scheduled by Airflow, loading StarRocks.

This repo rebuilds that migration from scratch with synthetic data and runs the old and new pipelines side by side on the same stream of Orders.

![Live Orders flow into Elasticsearch, then into StarRocks every minute through SeaTunnel, and into Postgres every 5 minutes through a Python cron job](docs/pipeline.svg)

## Watch it run

**[Open the Replay](https://yazidyaakub.github.io/starrocks-seatunnel-pipeline/)** and press Play.

The Replay is a web page that plays back a real recorded Run of this repo in about a minute: Orders arriving, every Batch and cron run moving data, how far behind each store falls, and both stores answering the same analytics questions. Click any Batch to read its SeaTunnel job and the StarRocks tables it wrote to. Switch to **Failure drill** to watch a Batch crash and the pipeline recover. Nothing in it is simulated; every number comes from a recording in [`recordings/`](recordings/).

## How it works

```mermaid
flowchart LR
    live["Live Orders<br/>20 per second"] --> es[("Elasticsearch")]

    subgraph modern ["Modern pipeline"]
        airflow["Airflow<br/>every minute"] -. starts .-> batch["SeaTunnel Batch<br/>re-reads 2 minutes back"]
        batch --> sr[("StarRocks")]
    end

    subgraph legacy ["Legacy pipeline"]
        cron["Python cron<br/>Orders every 5 min"] --> pg[("Postgres")]
    end

    es --> batch
    es --> cron
    sr --> check{"Checker:<br/>do all stores agree?"}
    pg --> check
    check -- passes --> rec["Recording"] --> replay["Replay<br/>on GitHub Pages"]
```

- **Legacy pipeline:** one cron schedule per index. Each run copies only what changed since the newest timestamp it copied last time, and upserts it into Postgres.
- **Modern pipeline:** every minute Airflow starts a SeaTunnel Batch that copies everything updated up to a cutoff into StarRocks. Each Batch also re-reads the 2 minutes before the previous cutoff, so updates that arrive late are not lost.
- **A Run** loads 3 million Orders of history, then 10 minutes of live Orders. Afterwards a checker compares all three stores; only a Run that passes is published.
- **A Failure drill** crashes one Batch on purpose and writes two late updates behind the cutoff.

## Results

Recorded on one 4 vCPU / 16 GB machine:

| | StarRocks (Modern) | Postgres (Legacy) |
|---|---|---|
| How old the newest Order was, typically | 33 s | 129 s |
| Assets under management per Fund per day | 245 ms | 1,380 ms |
| Order volume per Fund per hour, last 30 days | 99 ms | 264 ms |

In the Failure drill, the next Batch re-read the crashed Batch's window and nothing was lost. StarRocks caught the late update inside its 2-minute re-read window; Postgres missed both late updates.

## Run it yourself

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/YazidYaakub/starrocks-seatunnel-pipeline?quickstart=1)

Needs Docker and about 8 GB of free memory.

```sh
make run       # a full Run, about 25 minutes; writes and checks recordings/run.json
make drill     # a Failure drill
make replay    # the Replay at http://localhost:8000/replay/
make superset  # rebuild the Superset dashboard on the Gold layer by hand (a Run does it itself)
make metabase  # rebuild the Metabase dashboard on Postgres by hand (a Run does it itself)
make test
```

## What is simplified

- **Data** is synthetic. No code, data or names come from the original employer.
- **One machine:** single-node Elasticsearch and StarRocks, not clusters.
- **Legacy target:** a Postgres container stands in for the managed AWS database, and the reporting tool is left out.
- **Two details are my choices, not claims about production:** SeaTunnel runs on its Zeta engine (3.1.0), and Airflow submits each Batch to a running SeaTunnel server.
- **Batches, not streaming,** as in the original.
