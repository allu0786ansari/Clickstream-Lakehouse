-- UPDATED — now reads Gold directly instead of recomputing the metric
-- in SQL against raw_events. Closes the "computed twice" gap: this is
-- the exact same number Phase 4's streaming job already calculated,
-- synced into Postgres by sync_gold_to_postgres.py.

select
    window_start,
    window_end,
    active_shoppers
from gold_active_shoppers_5min
where window_start > now() - interval '6 hours'
order by window_start;