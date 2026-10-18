-- Dashboard: Customer Analytics | dataset: customers, sales and average basket by member card
SELECT `Member Card`, `Customers`, `Net Sales`, `Average Basket`
FROM gold.v_loyalty_mix
ORDER BY `Net Sales` DESC
