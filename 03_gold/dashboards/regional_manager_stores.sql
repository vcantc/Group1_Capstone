-- Dashboard: Regional Manager | dataset: store performance for the viewer's regions
SELECT `Year`, `Store`, `City`, `Region`, `Units`, `Net Sales`, `Profit`, `Rank`
FROM gold.v_store_sales
ORDER BY `Year`, `Net Sales` DESC
