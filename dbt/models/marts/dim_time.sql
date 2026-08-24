-- Built from observed (event_date, event_hour) combinations rather than
-- a generated calendar spine â€” sufficient at this project's scale.
-- dbt_utils.date_spine() is the standard fix if a full contiguous
-- calendar (including hours with zero events) is needed later.

with events as (
    select distinct event_date, event_hour from {{ ref('stg_events') }}
)

select
    event_date,
    event_hour,
    extract(dow from event_date) as day_of_week,
    extract(dow from event_date) in (0, 6) as is_weekend
from events
