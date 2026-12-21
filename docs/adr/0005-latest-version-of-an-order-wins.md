# Pick up changed documents by last-updated time; the latest version of an Order wins

Orders change after they are created (`pending` → `filled` or `cancelled`), so a Batch that copied only newly created documents would leave StarRocks showing stale statuses forever. Each Batch therefore selects documents by their last-updated time, and the StarRocks tables use the Primary Key table type so a re-copied Order replaces its earlier row instead of adding a second one. A side effect is that re-running a Batch is safe: copying the same documents twice leaves the same result.

## Considered Options

- Immutable Orders (append-only, select by created time): simpler, but unrealistic and hides the main correctness problem of incremental copying.
- Duplicate-key or append tables with de-duplication at query time: pushes the problem onto every query, including the Benchmark questions.
