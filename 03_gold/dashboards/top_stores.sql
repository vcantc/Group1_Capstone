-- Dashboard: Sales & Profit | dataset: top 10 stores per year by net sales
SELECT `Year`, `Rank`, `Store`, `City`, `Region`, `Units`, `Net Sales`, `Profit`
FROM gold.v_store_sales
WHERE `Rank` <= 10
ORDER BY `Year`, `Rank`
