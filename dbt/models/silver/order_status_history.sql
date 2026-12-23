{{ config(unique_key=['order_id', 'seq'], buckets=8, distributed_by=['order_id']) }}
-- Each Order's Status history array split into one row per entry, numbered from 1.
-- Entries are only ever added, so merging on (order_id, seq) keeps the history whole.
with changed as (
  select order_id, cast(parse_json(status_history) as array<json>) as entries
  from {{ source('bronze', 'orders') }}
  {{ in_window() }}
)
select
  changed.order_id,
  cast(e.seq as int)                                      as seq,
  cast(get_json_string(e.entry, '$.status') as varchar(12)) as status,
  cast(get_json_string(e.entry, '$.at') as datetime)        as at
from changed,
  unnest(changed.entries, array_generate(1, array_length(changed.entries))) as e(entry, seq)
