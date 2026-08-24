-- Conversion funnel: how many sessions reached each stage.
-- Paste directly into Metabase's SQL question editor, visualize as Funnel.

select
    count(*) filter (where view_count > 0)        as sessions_with_view,
    count(*) filter (where add_to_cart_count > 0)  as sessions_with_add_to_cart,
    count(*) filter (where purchase_count > 0)     as sessions_with_purchase
from fact_user_sessions;
