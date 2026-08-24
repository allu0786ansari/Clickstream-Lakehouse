-- NOTE: price is generated per-event by the Phase 2 producer, not
-- pinned to a fixed product catalog â€” a deliberate simplification.
-- avg_observed_price is an observed average across events, not a
-- canonical list price. A real product dimension would fix this.

with events as (
    select * from {{ ref('stg_events') }}
)

select
    product_id,
    category,
    count(*) as total_events,
    count(*) filter (where event_type = 'purchase') as total_purchases,
    round(avg(price)::numeric, 2) as avg_observed_price
from events
group by product_id, category
