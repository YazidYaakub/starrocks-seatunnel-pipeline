# StarRocks + SeaTunnel: rebuilding a slow analytics pipeline

**[Watch the Replay](https://yazidyaakub.github.io/starrocks-seatunnel-pipeline/)**: press Play and see a recorded Run of both pipelines, side by side.

At a fintech, Orders, Deposits and Fund prices lived in Elasticsearch. A Python cron job copied them into a row-store database for Metabase, which was slow for analytics. I moved the pipeline to SeaTunnel Batches, scheduled by Airflow, loading StarRocks. This repo rebuilds that migration from scratch with synthetic data, so anyone can run it and check the numbers.

## What you are looking at

- **Legacy pipeline:** Elasticsearch → Python cron, one schedule per index (Orders every 5 min, the rest every 15) → Postgres. Each run copies what changed since its Last-copied time ([ADR 0009](docs/adr/0009-legacy-pipeline-copies-incrementally-per-index.md)).
- **Modern pipeline:** Elasticsearch → a SeaTunnel Batch every minute, started by Airflow → StarRocks Primary Key tables. Each Batch re-reads a 2-minute Overlap window so late updates are not lost ([ADR 0007](docs/adr/0007-reread-an-overlap-window.md)).
- **A Run** loads 3 million Orders of history, then 10 minutes of live Orders at 20 per second, measures Freshness in both stores, and asks both the same two Benchmark questions. A **Failure drill** crashes one Batch and writes two Late documents.
- **A checker** compares all three stores after every Run. Only Recordings that pass are published to the Replay; CI and the Pages deploy enforce it.

Recorded result on one 4 vCPU / 16 GB machine: the newest Order was typically 32 s old in StarRocks against 140 s in Postgres, and the Benchmark questions ran 2.5 to 6.6 times faster on StarRocks. Every figure in the Replay comes from a Recording in [`recordings/`](recordings/).

## Run it yourself

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/YazidYaakub/starrocks-seatunnel-pipeline?quickstart=1)

Needs Docker and about 8 GB of free memory ([measured](docs/memory.md)).

```sh
make run       # a full Run (about 25 minutes); writes and checks recordings/run.json
make drill     # a Failure drill
make replay    # the Replay at http://localhost:8000/replay/
make superset  # optional: Superset on StarRocks with the Benchmark questions
make test
```

The published Recordings were made on an Azure VM managed with Terraform (`infra/`, [ADR 0008](docs/adr/0008-runs-happen-on-a-terraform-managed-azure-vm.md)).

## What is simplified

- **Data:** synthetic, generated here. No code, data or names come from the original employer ([ADR 0002](docs/adr/0002-synthetic-data-and-no-employer-material.md)).
- **Scale:** one machine, single-node Elasticsearch and StarRocks (all-in-one image), not clusters.
- **Legacy target:** a Postgres container stands in for the managed AWS database, and Metabase is left out.
- **Unconfirmed details are the demo's choices, not claims about production:** SeaTunnel runs on its Zeta engine at version 3.1.0, and Airflow submits each Batch to a running SeaTunnel server through its REST API.
- **Batches, not streaming:** as in the original, the Modern pipeline is scheduled Batches ([ADR 0003](docs/adr/0003-scheduled-incremental-batches-not-streaming.md)).

## More

- [Glossary](GLOSSARY.md): the words the code and the Replay use.
- [Decisions](docs/adr/): why it is built this way.

Built by Yazid Yaakub, Data Engineer. MIT licence.
