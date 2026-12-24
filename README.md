# StarRocks + SeaTunnel: rebuilding a slow analytics pipeline

[![CI](https://github.com/YazidYaakub/starrocks-seatunnel-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/YazidYaakub/starrocks-seatunnel-pipeline/actions/workflows/ci.yml)
[![Watch the replay](https://img.shields.io/badge/replay-watch_it_run-257de0)](https://yazidyaakub.github.io/starrocks-seatunnel-pipeline/)
[![MIT licence](https://img.shields.io/badge/licence-MIT-555555)](LICENSE)

![StarRocks](https://img.shields.io/badge/StarRocks-4B5CC4)
![Apache SeaTunnel](https://img.shields.io/badge/Apache%20SeaTunnel-3A6EA5)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B)
![Elasticsearch](https://img.shields.io/badge/Elasticsearch-005571?logo=elasticsearch&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Apache Superset](https://img.shields.io/badge/Apache%20Superset-20A6C9?logo=apachesuperset&logoColor=white)
![Metabase](https://img.shields.io/badge/Metabase-509EE3?logo=metabase&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-844FBA?logo=terraform&logoColor=white)
![Python 3.12](https://img.shields.io/badge/Python%203.12-3776AB?logo=python&logoColor=white)

At a fintech, Orders, Deposits and Fund prices lived in Elasticsearch. A Python cron job copied them into a row-store database for reporting, and analytics on it were slow. I moved the pipeline to SeaTunnel Batches, scheduled by Airflow, loading StarRocks.

This repo rebuilds that migration from scratch with synthetic data and runs the old and new pipelines side by side on the same stream of Orders. On the new side it adds what I would build today: Bronze, Silver and Gold layers in StarRocks, made by dbt with tests, read by Superset. Those layers, dbt and Superset are this demo's design, not a description of the original system.

![Live Orders flow into Elasticsearch. Every minute SeaTunnel lands them in the Bronze layer in StarRocks, dbt builds and tests Silver and refreshes Gold, and Superset reads Gold. Every 5 minutes a Python cron job flattens them into Postgres, which Metabase reads.](docs/pipeline.svg)

## Watch it run

**[Open the Replay](https://yazidyaakub.github.io/starrocks-seatunnel-pipeline/)** and press Play.

The Replay is a web page that plays back a real recorded Run of this repo in about a minute: Orders arriving, every Batch and cron run moving data through the layers, how far behind each pipeline falls, the same analytics questions answered three ways, and both dashboards timed. Click any Batch to see how long each step took, which dbt tests ran, its SeaTunnel job and the tables it wrote to. Switch to **Failure drill** to watch a Batch crash and the pipeline recover. Nothing in it is simulated; every number comes from a recording in [`recordings/`](recordings/).

## How it works

```mermaid
flowchart LR
    live["Live Orders<br/>20 per second"] --> es[("Elasticsearch<br/>nested documents")]

    subgraph modern ["Modern pipeline"]
        airflow["Airflow<br/>every minute"] -. starts .-> batch["SeaTunnel Batch<br/>re-reads 2 minutes back"]
        batch --> bronze[("Bronze<br/>documents as landed")]
        bronze -- "dbt + tests" --> silver[("Silver<br/>flat tables")]
        silver -- dbt --> gold[("Gold<br/>summaries")]
        gold --> superset["Superset"]
    end

    subgraph legacy ["Legacy pipeline"]
        cron["Python cron<br/>flatten + split, every 5 min"] --> pg[("Postgres")]
        pg --> metabase["Metabase"]
    end

    es --> batch
    es --> cron
    silver --> check{"Checker:<br/>do Silver and Postgres agree?"}
    pg --> check
    check -- passes --> rec["Recording"] --> replay["Replay<br/>on GitHub Pages"]
```

- **The documents are nested:** each Order carries its investor and Fund as objects and its Status history as an array.
- **Legacy pipeline:** one cron schedule per index. Each run copies only what changed since the newest timestamp it copied last time, flattens the objects into columns, splits the Status history into a child table, and upserts it all into Postgres. Metabase queries Postgres directly.
- **Modern pipeline:** every minute Airflow starts a Batch. SeaTunnel copies everything updated up to a cutoff into Bronze, keeping the nested parts as JSON. Then dbt rebuilds that window of Silver (the same flat tables Legacy makes), runs its tests, and refreshes the Gold summaries Superset reads. If any step fails, the Batch fails and the next one re-reads the same window. Each Batch also re-reads the 2 minutes before the previous cutoff, so updates that arrive late are not lost.
- **A Run** loads 3 million Orders of history, then 10 minutes of live Orders. Afterwards a checker compares Silver with Postgres table by table, row by row; only a Run that passes is published.
- **A Failure drill** crashes one Batch on purpose and writes two late updates behind the cutoff.

## Results

Recorded on one 4 vCPU / 16 GB machine:

| | Modern | Legacy |
|---|---|---|
| How old the newest Order was, typically | 40 s (Silver) | 103 s (Postgres) |
| Assets under management per Fund per day | 80 ms from Gold (196 ms as SQL on Silver) | 1,380 ms |
| Order volume per Fund per hour, last 30 days | 83 ms from Gold (85 ms as SQL on Silver) | 268 ms |
| Dashboard charts (the two questions above), cache off | Superset on Gold: 805 and 545 ms | Metabase on Postgres: 1,500 and 671 ms |

Every Batch ran 19 dbt tests on Silver before Gold was refreshed. In the Failure drill, the next Batch re-read the crashed Batch's window and nothing was lost. The Modern pipeline caught the late update inside its 2-minute re-read window; Postgres missed both late updates.

## Run it yourself

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/YazidYaakub/starrocks-seatunnel-pipeline?quickstart=1)

Needs Docker and a 16 GB machine; the whole stack peaks at about 11 GB (see [`docs/memory.md`](docs/memory.md)).

```sh
make run       # a full Run, about 50 minutes; writes and checks recordings/run.json
make drill     # a Failure drill
make replay    # the Replay at http://localhost:8000/replay/
make superset  # rebuild the Superset dashboard on the Gold layer by hand (a Run does it itself)
make metabase  # rebuild the Metabase dashboard on Postgres by hand (a Run does it itself)
make test
```

## Dataset

**[Download the full dataset](https://github.com/YazidYaakub/starrocks-seatunnel-pipeline/releases/tag/dataset-v1)**: the 3 million nested Orders, 300,000 Deposits and 7,300 Fund prices the recorded Run started from, as compressed JSON Lines. All of it is synthetic, and under this repo's MIT licence. It is a release, not part of the repo, so cloning stays quick. You don't need it to run the demo, which makes its own data.

## What is simplified

- **Data** is synthetic. No code, data or names come from the original employer.
- **One machine:** single-node Elasticsearch and StarRocks, not clusters.
- **Legacy target:** a Postgres container stands in for the managed AWS database.
- **Layers, dbt and Superset** on the Modern side are my design for this demo, not a description of the original system.
- **Two details are my choices, not claims about production:** SeaTunnel runs on its Zeta engine (3.1.0), and Airflow submits each Batch to a running SeaTunnel server.
- **Batches, not streaming,** as in the original.
