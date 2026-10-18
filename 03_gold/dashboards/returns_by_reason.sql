-- Dashboard: Returns Analysis | dataset: returns by reason and category
SELECT `Month`, `Reason`, `Category`, `Returned Units`, `Return Value`
FROM gold.v_returns_by_reason
ORDER BY `Month`, `Reason`
