# StarRocks + SeaTunnel pipeline demo

A portfolio demo that rebuilds a production analytics migration on synthetic investment-platform data, so a visitor can watch it work.

## Pipelines

**Legacy pipeline**:
The original path being replaced: data copied from Elasticsearch by scheduled Python scripts into Postgres, queried by a BI tool.
_Avoid_: old ETL, v1

**Modern pipeline**:
The replacement path: SeaTunnel moves data from Elasticsearch into StarRocks for analytical queries.
_Avoid_: new ETL, v2, the platform

**Batch**:
One scheduled pass of the Modern pipeline that copies only the documents created or changed since the previous Batch.
_Avoid_: sync, load, job (a SeaTunnel job is how a Batch is carried out, not the Batch itself)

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

**Run**:
One real execution of the pipeline end to end on the visitor-independent stack, from data generation to query results.
_Avoid_: session, test, execution

**Recording**:
The captured logs, metrics and query results of one Run.
_Avoid_: snapshot, export, dump

**Replay**:
The animated playback of a Recording on the portfolio site, started by the visitor.
_Avoid_: live demo, simulation, animation
