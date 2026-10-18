-- Dashboard: Customer Analytics | dataset: repeat behaviour and lifetime value per customer
SELECT `Customer ID`, `Member Card`, `First Purchase`, `Last Purchase`, `Purchase Days`, `Lifetime Net Sales`,
       `Average Basket`, `Repeat Customer`
FROM gold.v_customer_summary
