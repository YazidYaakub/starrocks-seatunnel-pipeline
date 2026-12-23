-- The last Status history entry is the Order's current status.
select o.order_id
from {{ ref('orders') }} o
join (
  select order_id, max(seq) as last_seq from {{ ref('order_status_history') }} group by order_id
) l on l.order_id = o.order_id
join {{ ref('order_status_history') }} h on h.order_id = l.order_id and h.seq = l.last_seq
where h.status <> o.status
