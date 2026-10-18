-- Dashboard: Sales & Profit | dataset: profit by product category per month
SELECT `Month`, `Category`, `Channel`, `Units`, `Net Sales`, `Profit`, `Margin %`, `Growth %`
FROM gold.v_sales_monthly_category
ORDER BY `Month`, `Category`, `Channel`
