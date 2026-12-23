{{ config(distributed_by=['fund_id'], buckets=2) }}
-- Benchmark question 1, answered ahead of time: assets under management per
-- Fund per day (units held from filled Orders up to each day, times that day's price).
with daily as (
  select fund_id, date(created_at) as d,
         sum(case when side = 'buy' then units else -units end) as net_units
  from {{ ref('orders') }}
  where status = 'filled'
  group by fund_id, date(created_at)
)
select p.fund_id, p.price_date,
       sum(coalesce(d.net_units, 0)) over (partition by p.fund_id order by p.price_date
                                           rows between unbounded preceding and current row) * p.price as aum
from {{ ref('fund_prices') }} p
left join daily d on d.fund_id = p.fund_id and d.d = p.price_date
