-- Each Order's Status history has one entry per position.
select order_id, seq, count(*) as entries
from {{ ref('order_status_history') }}
group by order_id, seq
having count(*) > 1
