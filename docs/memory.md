# Memory budget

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

## With Superset on

Measured on 2026-12-23 on the same VM, right after a Failure drill, with the whole stack up and the starting dashboard (both Benchmark questions) just loaded: Superset 6.1.0 used 426 MB of its 1.5 GB limit, and the whole stack about 8.0 GB (Elasticsearch 2,132 MB, StarRocks 2,392 MB, Airflow 1,621 MB, Postgres 795 MB, SeaTunnel 607 MB, Superset 426 MB). Superset now starts with the stack, and every Run builds and times its dashboard on the Gold layer (ADR 0010).

Elasticsearch was raised from 2 GB to 3 GB after the clean Run: with a 1 GB heap, a 2 GB limit left too little file cache for the published index, and paging through it for the Legacy pipeline's first copy slowed from under 3 minutes to about 20.

## Codespaces

Checked on 2026-12-22 in a 4-core, 16 GB Codespace built from `.devcontainer/`: a one-Batch test Run passed. With the full stack up and idle the Codespace used 5.2 GB of 16 GB (Elasticsearch 1.5 GB, Airflow 1.2 GB, StarRocks 1.0 GB, SeaTunnel 0.36 GB, Postgres 0.12 GB). The first start takes about 15 minutes because it builds the SeaTunnel and Airflow images.
