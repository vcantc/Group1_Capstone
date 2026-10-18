-- Dashboard: Returns Analysis | dataset: return rate and return value by month, region and category
SELECT `Month`, `Region`, `Category`, `Returned Units`, `Sold Units`, `Return Rate %`, `Return Value`, `Return Value %`
FROM gold.v_returns_monthly
ORDER BY `Month`, `Region`, `Category`
