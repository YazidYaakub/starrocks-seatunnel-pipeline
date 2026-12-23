{{ config(distributed_by=['fund_id'], buckets=2) }}
-- Benchmark question 2, answered ahead of time: Order count and value per Fund
-- per hour. The question's 30-day range is a filter on this.
select fund_id, date_trunc('hour', created_at) as hour, count(*) as orders, sum(amount) as value
from {{ ref('orders') }}
group by fund_id, date_trunc('hour', created_at)
