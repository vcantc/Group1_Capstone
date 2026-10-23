-- Persona tests (requirement 70). Run each block as a real member of that group, in a SQL
-- editor with the project catalog selected, and keep a screenshot of every result next to this query text.
-- Setup: run 03_gold/03_gold_views with regional_manager = <test user> and regional_manager_region = North West,
-- or add the test user to the account groups `Regional Managers` and `north_west`.

-- ============================================================ H1 Regional manager (North West)
-- Expect: only 'North West'.
SELECT DISTINCT `Region` FROM gold.v_sales_monthly_region;
SELECT DISTINCT `Region` FROM gold.v_returns_monthly;
SELECT DISTINCT `Region` FROM gold.v_store_sales;
-- Expect: permission denied (no grant on the tables behind the views).
SELECT count(*) FROM gold.fact_sales;
-- As an admin afterwards: the per-region totals add up to the unfiltered total.
SELECT `Region`, SUM(`Net Sales`) FROM gold.v_sales_monthly_region GROUP BY ROLLUP (`Region`);

-- ============================================================ H2 Analyst
-- Expect: names, email and phone show ***MASKED***.
SELECT `First Name`, `Last Name`, `Email`, `Phone`, `City` FROM gold.v_customers LIMIT 5;
-- Expect: Cost, Profit and Margin % are NULL; Net Sales is visible.
SELECT `Month`, `Region`, `Net Sales`, `Cost`, `Profit`, `Margin %` FROM gold.v_sales_monthly_region LIMIT 5;
-- Expect: permission denied.
SELECT count(*) FROM silver.customers;
SELECT count(*) FROM quarantine.transactions;

-- ============================================================ H3 Executive
-- Expect: every region, PII masked, Profit visible.
SELECT DISTINCT `Region` FROM gold.v_sales_monthly_region;
SELECT `First Name`, `Email` FROM gold.v_customers LIMIT 5;
SELECT `Month`, `Region`, `Profit`, `Margin %` FROM gold.v_sales_monthly_region LIMIT 5;

-- ============================================================ H4 Data engineer
-- Expect: clear PII, all regions, and access to Silver and quarantine.
SELECT `First Name`, `Email` FROM gold.v_customers LIMIT 5;
SELECT count(*) FROM silver.customers;
SELECT count(*) FROM quarantine.transactions;
SELECT customer_id, customer_city, effective_from, effective_to, is_current
FROM gold.dim_customer WHERE customer_id IN (
  SELECT customer_id FROM gold.dim_customer GROUP BY customer_id HAVING count(DISTINCT customer_city) > 1 LIMIT 1)
ORDER BY effective_from;   -- SCD2 evidence: a customer who moved
