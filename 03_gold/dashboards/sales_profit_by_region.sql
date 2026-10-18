-- Dashboard: Sales & Profit | dataset: monthly revenue, profit, margin and growth by region and channel
-- Reads the secure view only (masks and region filter applied). Run with the project catalog selected.
SELECT `Month`, `Region`, `Channel`, `Units`, `Gross Sales`, `Discount`, `Net Sales`, `Cost`, `Profit`, `Margin %`, `Growth %`
FROM gold.v_sales_monthly_region
ORDER BY `Month`, `Region`, `Channel`
