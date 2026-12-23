{{ config(unique_key=['deposit_id'], buckets=4, distributed_by=['deposit_id']) }}
select
  deposit_id,
  cast(get_json_string(investor, '$.investor_id')  as varchar(16)) as investor_id,
  cast(get_json_string(investor, '$.country')      as varchar(2))  as investor_country,
  cast(get_json_string(investor, '$.risk_profile') as varchar(16)) as investor_risk_profile,
  amount,
  created_at,
  updated_at
from {{ source('bronze', 'deposits') }}
{{ in_window() }}
