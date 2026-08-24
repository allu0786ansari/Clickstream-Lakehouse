-- Thin pass-through over the source. Every mart model reads from this,
-- never straight from raw_events, so a source-column rename is a
-- one-file fix instead of a hunt through every downstream model.

with source as (
    select * from {{ source('raw', 'raw_events') }}
)

select
    event_id,
    event_type,
    user_id,
    session_id,
    product_id,
    category,
    price,
    event_timestamp,
    ip_address,
    region,
    is_late,
    event_date,
    event_hour,
    revenue
from source
