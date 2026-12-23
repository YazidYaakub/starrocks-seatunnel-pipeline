{{ config(unique_key=['order_id'], buckets=8, distributed_by=['order_id']) }}
-- One row per Order, latest version wins; the investor and fund objects become columns.
select
  order_id,
  cast(get_json_string(investor, '$.investor_id')  as varchar(16)) as investor_id,
  cast(get_json_string(investor, '$.country')      as varchar(2))  as investor_country,
  cast(get_json_string(investor, '$.risk_profile') as varchar(16)) as investor_risk_profile,
  cast(get_json_string(fund, '$.fund_id')          as varchar(8))  as fund_id,
  cast(get_json_string(fund, '$.name')             as varchar(64)) as fund_name,
  cast(get_json_string(fund, '$.currency')         as varchar(3))  as fund_currency,
  side,
  units,
  amount,
  status,
  created_at,
  updated_at
from {{ source('bronze', 'orders') }}
{{ in_window() }}
