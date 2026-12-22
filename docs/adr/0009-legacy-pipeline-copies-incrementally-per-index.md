# The Legacy pipeline copies incrementally, one schedule per index

The Legacy pipeline is rebuilt the way it ran, not as a strawman. Each index has its own scheduled Python job (Orders every 5 minutes; Deposits and Fund prices every 15). A job reads only documents whose last-updated time is strictly after that index's Last-copied time, upserts them into Postgres by ID, then saves the newest last-updated time it copied as the new Last-copied time.

A full reload on every run was considered and rejected: nobody runs that in production, and it would make the Modern pipeline look better for the wrong reason.

## Consequences

- Both pipelines are incremental, so the comparison is about Freshness (5 to 15 minutes against about 1), query speed on the Benchmark questions, and behaviour on Late documents.
- The Legacy pipeline has no Overlap window: a Late document with a last-updated time at or before the saved Last-copied time is never copied. The Failure drill shows this beside the Modern pipeline catching it (ADR 0007).
- The schedules and the strict "after" rule follow the owner's account of the original system; no employer code or configuration is used (ADR 0002).
