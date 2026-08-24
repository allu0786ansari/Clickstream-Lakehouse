with events as (
    select * from {{ ref('stg_events') }}
)

select
    user_id,
    min(event_timestamp) as first_seen_at,
    count(distinct session_id) as total_sessions,
    sum(revenue) as lifetime_revenue,
    count(*) filter (where event_type = 'purchase') as total_purchases
from events
group by user_id
