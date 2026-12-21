# Rebuild the production pattern on synthetic data, with no employer material

This demo reproduces a migration the author ran in production as a data engineer at a fintech: Elasticsearch-sourced data moved off a Legacy pipeline (scheduled Python scripts into a relational database behind a BI tool) onto SeaTunnel and StarRocks. To keep it shareable, all data is generated for a fictional investment platform, and no employer code, configuration, schemas or data are used. The repo and site describe the origin as "a fintech" without naming the company.

## Consequences

- Elasticsearch stays the source even though a simpler demo could start from a SQL database, because that is what the real pipeline read from.
- Schemas, volumes and query patterns are invented to be plausible, not copied, so they must not be presented as the employer's.
