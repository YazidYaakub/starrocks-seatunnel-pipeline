# Each Batch re-reads an Overlap window before the previous Cutoff

A document can reach Elasticsearch after the Batch covering its last-updated time has already run (indexing delay, refresh interval, clock skew), so a Batch that started exactly at the previous Cutoff would skip it forever. Each Batch therefore starts a short Overlap window (about 2 minutes) before the previous Cutoff. Re-reading is safe because the latest version of an Order replaces its earlier row (ADR 0005), so the only cost is copying some documents twice.

## Consequences

- A Late document older than the Overlap window is still missed; the Failure drill shows both a caught and a missed case, and the window size is a trade-off between safety and repeated work.
