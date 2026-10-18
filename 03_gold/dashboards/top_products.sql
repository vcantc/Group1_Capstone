-- Dashboard: Sales & Profit | dataset: top 10 products per year by net sales
SELECT `Year`, `Rank`, `Product`, `Brand`, `Category`, `Units`, `Net Sales`, `Profit`
FROM gold.v_product_sales
WHERE `Rank` <= 10
ORDER BY `Year`, `Rank`
