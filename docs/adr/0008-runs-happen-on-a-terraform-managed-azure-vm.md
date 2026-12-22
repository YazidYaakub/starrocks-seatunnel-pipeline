# Published Runs happen on a Terraform-managed Azure VM, not a laptop

The full stack (StarRocks, Elasticsearch, SeaTunnel, Airflow, Postgres and two years of data) needs more disk and memory than the author's laptop can spare, so every Run that produces a published Recording happens on one Azure VM: Standard_D4as_v4 (4 AMD cores, 16 GB) in East Asia, defined in Terraform so it can be created and destroyed with one command and is switched off when unused. A non-burstable size was chosen over cheaper burstable ones because CPU throttling during a Run would distort the Benchmark timings that the Replay publishes. Recordings state the machine they ran on, and Codespaces remains the "run it yourself" path for visitors.

## Considered Options

- Laptop: not enough free disk for the images and data.
- Codespaces only: about 30 to 45 hours a month of a 4-core machine, too tight for development plus full Runs.
- Burstable VM sizes (B-series): about 30% cheaper, but throttle under sustained load.
- ARM D4ps_v5: cheaper and matches the author's Mac, but the Azure for Students subscription grants 0 vCPUs for that family in every allowed region.
- Plain `az` commands instead of Terraform: faster to start, but harder to tear down completely and to reproduce.
