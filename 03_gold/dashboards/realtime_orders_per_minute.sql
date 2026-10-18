-- Dashboard: Real-Time Orders | dataset: orders, revenue and active customers per minute
-- The dashboard narrows it to the last hour with a date filter; the dataset keeps every minute so tests can tie out.
SELECT `Minute`, `Orders`, `Order Lines`, `Cancelled Orders`, `Revenue`, `Active Customers`, `Latest Event`
FROM gold.v_orders_per_minute
ORDER BY `Minute` DESC
