# StarRocks + SeaTunnel pipeline demo

A portfolio demo that rebuilds a production analytics migration on synthetic investment-platform data, so a visitor can watch it work.

## Pipelines

**Legacy pipeline**:
The original path being replaced: one scheduled Python script per index copies new and changed documents from Elasticsearch into Postgres, flattening nested objects into columns and splitting nested arrays into child tables on the way, and Metabase queries Postgres.
_Avoid_: old ETL, v1

**Last-copied time**:
The newest last-updated time the Legacy pipeline has copied for one index; its next run copies only documents updated after it.
_Avoid_: Cutoff (that belongs to the Modern pipeline), watermark (in prose for non-engineers)

**Modern pipeline**:
The replacement path: SeaTunnel moves data from Elasticsearch into StarRocks for analytical queries, and Superset queries StarRocks.
_Avoid_: new ETL, v2, the platform

**Batch**:
One scheduled pass of the Modern pipeline that copies only the documents created or changed since the previous Batch, then carries them through the Bronze, Silver and Gold layers; if any step fails, the whole Batch fails.
_Avoid_: sync, load, job (a SeaTunnel job is how a Batch is carried out, not the Batch itself)

**Bronze layer**:
The StarRocks tables holding each Elasticsearch document as it arrived, with its nested parts kept as raw JSON.
_Avoid_: raw zone, landing tables, staging

**Silver layer**:
The StarRocks tables holding the latest version of each document, with nested objects flattened into columns and nested arrays split into child tables: the same shape the Legacy pipeline writes into Postgres.
_Avoid_: clean layer, curated tables

**Gold layer**:
Pre-computed answers to the Benchmark questions, refreshed by every Batch and read by Superset.
_Avoid_: marts, cache, summary tables

**Cutoff**:
The last-updated time up to which a Batch copies documents; the next Batch starts from it.
_Avoid_: watermark (in prose for non-engineers), checkpoint, bookmark

**Overlap window**:
The short span before the previous Cutoff that each Batch reads again, so documents that land late are not skipped.
_Avoid_: buffer, lookback, grace period

**Late document**:
A document whose last-updated time is earlier than a Cutoff that has already passed, because it reached Elasticsearch after that Batch ran.
_Avoid_: delayed record, straggler

**Freshness**:
How old the newest Order visible in the Silver layer (Modern pipeline) or in Postgres (Legacy pipeline) is at a given moment.
_Avoid_: latency, lag, delay

## The investment platform

**Investor**:
A fictional customer of the platform, known only by a synthetic ID.
_Avoid_: user, customer, client, account

**Fund**:
An investment product that Investors buy and sell units of.
_Avoid_: product, portfolio, asset

**Order**:
An Investor's instruction to buy or sell units of one Fund.
_Avoid_: trade, transaction, purchase

**Status history**:
The list of status changes an Order went through, each with the time it happened; nested inside the Order document as an array.
_Avoid_: events, audit trail, timeline

**Order status**:
Where an Order stands: `pending` when placed, then `filled` or `cancelled`. Only a `filled` Order changes what an Investor holds.
_Avoid_: state, stage

**Deposit**:
Money an Investor pays into their account on the platform.
_Avoid_: top-up, funding, payment

**Fund price**:
The price of one unit of a Fund on a given day.
_Avoid_: NAV (use only when explaining the term), quote, rate

**Assets under management**:
The value of everything Investors hold in a Fund on a day: units held from filled Orders up to that day, times that day's Fund price.
_Avoid_: AUM in prose (fine in charts), portfolio value, balance

**Order volume**:
The number and value of Orders placed for a Fund in an hour.
_Avoid_: traffic, throughput, activity

## Showing the work

**Benchmark question**:
One of the two analytical questions every Run times on both pipelines: Assets under management per Fund per day, and Order volume per Fund per hour over the last 30 days.
_Avoid_: test query, benchmark (alone), report

**Dashboard load time**:
How long a dashboard chart answering a Benchmark question takes to come back, with the dashboard tool's cache off: Superset on the Modern pipeline, Metabase on the Legacy pipeline.
_Avoid_: page load, render time, Benchmark time (that is the raw SQL timing)

**Run**:
One real execution of the pipeline end to end, from data generation to query results.
_Avoid_: session, test, execution

**Failure drill**:
A Run in which a failure is caused on purpose (a Batch crashing halfway, or a Late document) to show the pipeline recovers without losing or duplicating Orders.
_Avoid_: chaos test, break it (fine as a button label), broken run

**Recording**:
The captured logs, metrics and query results of one Run.
_Avoid_: snapshot, export, dump

**Replay**:
The animated playback of a Recording on the portfolio site, started by the visitor.
_Avoid_: live demo, simulation, animation
