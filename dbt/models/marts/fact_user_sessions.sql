-- UPDATED — added first_product_id specifically so a real relationships
-- test to dim_products is possible. The session grain has no natural
-- product column otherwise (a session touches many products); this
-- picks the first product viewed/interacted with, by event_timestamp.

with events as (
    select * from {{ ref('stg_events') }}
)

select
    session_id,
    user_id,
    min(event_timestamp) as session_start,
    max(event_timestamp) as session_end,
    min(event_date) as event_date,
    (array_agg(product_id order by event_timestamp))[1] as first_product_id,
    count(*) as event_count,
    count(*) filter (where event_type = 'view_item') as view_count,
    count(*) filter (where event_type = 'add_to_cart') as add_to_cart_count,
    count(*) filter (where event_type = 'purchase') as purchase_count,
    sum(revenue) as session_revenue,
    (count(*) filter (where event_type = 'purchase')) > 0 as converted
from events
group by session_id, user_id