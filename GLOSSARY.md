# StarRocks + SeaTunnel pipeline demo

A portfolio demo that rebuilds a production analytics migration on synthetic investment-platform data, so a visitor can watch it work.

## Pipelines

**Legacy pipeline**:
The original path being replaced: data copied from Elasticsearch by scheduled Python scripts into a row-oriented relational database, queried by a BI tool.
_Avoid_: old ETL, v1

**Modern pipeline**:
The replacement path: SeaTunnel moves data from Elasticsearch into StarRocks for analytical queries.
_Avoid_: new ETL, v2, the platform

## Showing the work

**Run**:
One real execution of the pipeline end to end on the visitor-independent stack, from data generation to query results.
_Avoid_: session, test, execution

**Recording**:
The captured logs, metrics and query results of one Run.
_Avoid_: snapshot, export, dump

**Replay**:
The animated playback of a Recording on the portfolio site, started by the visitor.
_Avoid_: live demo, simulation, animation
