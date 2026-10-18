-- Dashboard: Regional Manager | dataset: revenue and profit for the regions the viewer may see
-- No region condition here on purpose: gold.region_filter inside the view decides what each viewer gets.
SELECT `Month`, `Region`, SUM(`Units`) AS `Units`, SUM(`Net Sales`) AS `Net Sales`, SUM(`Profit`) AS `Profit`
FROM gold.v_sales_monthly_region
GROUP BY `Month`, `Region`
ORDER BY `Month`, `Region`
