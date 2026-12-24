# Memory budget

## Before the layers (2026-12-22)

Measured on the Run machine (Azure Standard_D4as_v4: 4 vCPU, 16 GB) during the published Runs of 2026-12-22, at the ADR 0006 volume. Peaks come from `docker stats`, sampled every 15 s and stored in each Recording under `resources`.

| Service | Limit | Peak, clean Run | Peak, Failure drill |
|---|---|---|---|
| Elasticsearch (1 GB heap) | 3 GB | 1,962 MB (limit was 2 GB) | 2,783 MB |
| StarRocks (all-in-one) | 5 GB | 1,797 MB | 2,359 MB |
| Airflow (standalone) | 2 GB | 1,654 MB | 1,664 MB |
| Postgres | 2 GB | 834 MB | 807 MB |
| SeaTunnel server | 2 GB | 631 MB | 642 MB |
| Legacy pipeline | 768 MB | 43 MB | 43 MB |
| **Whole stack** | 14.8 GB of limits | **6.6 GB** | **7.9 GB** |

The base stack (Superset off) peaks under 8 GB, so it fits a 16 GB machine or Codespace with room to spare.

## With the layers, dbt, Superset and Metabase (ADR 0010)

Measured on 2026-12-23 in a fresh 4-core, 16 GB Codespace (the same size as the Run machine) during a full Run at the ADR 0006 volume: 3 million Orders, nested, through Bronze, Silver and Gold with dbt in every Batch, and Superset and Metabase dashboards built and timed. The Run passed the checker.

| Service | Limit | Peak |
|---|---|---|
| StarRocks (all-in-one; Bronze, Silver, Gold) | 5 GB | 3,787 MB |
| Elasticsearch (1 GB heap) | 3 GB | 2,264 MB |
| Airflow (standalone, runs dbt) | 3 GB | 2,002 MB (limit was 2 GB) |
| Postgres | 2 GB | 1,541 MB |
| Metabase (1 GB heap) | 2 GB | 1,465 MB |
| SeaTunnel server | 2 GB | 779 MB |
| Superset | 1.5 GB | 467 MB |
| Legacy pipeline | 768 MB | 50 MB |
| **Whole stack** | 19.3 GB of limits | **10.7 GB** |

The limits add up to more than 16 GB, but they are ceilings, not reservations; the stack peaks at 10.7 GB, leaving about 5 GB for the host. Airflow was raised from 2 GB to 3 GB after this Run: dbt now runs inside every Batch, and at 2 GB one of Airflow's processes was killed for memory (no Batch failed). Metabase was raised from 1.5 GB to 2 GB earlier, when its container stopped mid-Run.

Elasticsearch was raised from 2 GB to 3 GB after the clean Run: with a 1 GB heap, a 2 GB limit left too little file cache for the published index, and paging through it for the Legacy pipeline's first copy slowed from under 3 minutes to about 20.

## Codespaces

Checked on 2026-12-22 in a 4-core, 16 GB Codespace built from `.devcontainer/`: a one-Batch test Run passed. With the full stack up and idle the Codespace used 5.2 GB of 16 GB (Elasticsearch 1.5 GB, Airflow 1.2 GB, StarRocks 1.0 GB, SeaTunnel 0.36 GB, Postgres 0.12 GB). The first start takes about 15 minutes because it builds the SeaTunnel and Airflow images.

The published Run of 2026-12-23 on the Run machine peaked at 10.4 GB. Start a published Run on a fresh stack (`docker compose --profile legacy down` first): on a stack left up through two earlier Runs, StarRocks' backend was killed for memory during the first Batch.

Checked again on 2026-12-23 in a fresh Codespace with Superset and Metabase in the stack: a full-volume Run passed (numbers above). The Codespace forwards the Replay (8000), Airflow (8081), Superset (8088, admin / admin) and Metabase (3000) ports, private to its owner.
