# Move data in scheduled incremental Batches, not as a stream

The Modern pipeline runs as Airflow-scheduled SeaTunnel jobs, each copying only the Elasticsearch documents that arrived since the previous Batch into StarRocks. This copies how the production pipeline ran, and it is forced anyway: SeaTunnel's Elasticsearch source supports batch mode only, and Elasticsearch has no change log to stream from. A reader expecting "real-time" should know the freshness is one schedule interval, by design.

## Considered Options

- Streaming or CDC: not available from an Elasticsearch source in SeaTunnel, and not what production did.
- Full reload each run: simpler, but hides the watermark and re-run problems that make the pipeline worth showing.
