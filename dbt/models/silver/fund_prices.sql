{{ config(unique_key=['price_id'], buckets=2, distributed_by=['price_id']) }}
select
  price_id,
  cast(get_json_string(fund, '$.fund_id')  as varchar(8))  as fund_id,
  cast(get_json_string(fund, '$.name')     as varchar(64)) as fund_name,
  cast(get_json_string(fund, '$.currency') as varchar(3))  as fund_currency,
  price_date,
  price,
  updated_at
from {{ source('bronze', 'fund_prices') }}
{{ in_window() }}
