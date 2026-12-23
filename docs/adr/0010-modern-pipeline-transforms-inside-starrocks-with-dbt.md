# The Modern pipeline lands raw documents and transforms them inside StarRocks with dbt

Orders arrive in Elasticsearch as nested documents: `investor` and `fund` objects, and a Status history array. The Legacy pipeline reshapes them in Python before loading Postgres: objects become columns, the array becomes a child table (ETL). The Modern pipeline does the opposite: SeaTunnel lands each document unchanged in the Bronze layer, and dbt reshapes it inside StarRocks into the Silver layer (the same tables Postgres gets) and pre-computes the Benchmark answers in the Gold layer (ELT). Each Batch runs all three steps; if one fails, the Batch fails and its Cutoff does not move.

Flattening inside SeaTunnel was considered and rejected: SeaTunnel can read nested fields by path, but the demo would then repeat the Legacy design with a different tool, and a change to the shape would mean copying everything again from Elasticsearch instead of rebuilding Silver from Bronze. Plain SQL run by Airflow was the fallback; dbt was chosen because incremental merge models, data tests and lineage are how this layer is commonly built.

## Consequences

- Silver and Postgres must hold identical data, so the checker compares them row for row; a mismatch means one of the two transformations is wrong.
- Freshness is measured at Silver, the layer comparable to the Postgres tables. Gold holds totals rather than Orders, so its refresh time is reported per Batch instead.
- A Batch does more work than a plain copy, which shows in Batch durations.
- dbt-starrocks is tested by its maintainers against StarRocks 3.4; it was checked on 4.2.1 before building (incremental merge, array unnesting, materialized views all work).
- dbt rebuilds a materialized view from scratch on every run, so dbt creates the Gold layer once and each Batch refreshes it with StarRocks' own synchronous refresh.
