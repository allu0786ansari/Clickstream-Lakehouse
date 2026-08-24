-- Top 10 products by purchase count, with an estimated revenue figure.
-- estimated_revenue uses dim_products' avg_observed_price (see that
-- model's header comment) â€” an approximation, not a ledger-accurate
-- number, since price isn't pinned per product in this dataset.
-- Visualize as Table or Bar chart.

select
    product_id,
    category,
    total_purchases,
    avg_observed_price,
    round((total_purchases * avg_observed_price)::numeric, 2) as estimated_revenue
from dim_products
order by total_purchases desc
limit 10;
