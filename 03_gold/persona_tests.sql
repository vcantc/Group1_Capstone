-- Persona tests (requirement 70). Run each block as a real member of that group, in a SQL
-- editor with the project catalog selected, and keep a screenshot of every result next to this query text.
-- Setup: run 03_gold/03_gold_views with regional_manager = <test user> and regional_manager_region = North West,
-- or add the test user to the account groups `Regional Managers` and `north_west`.

-- ============================================================ H0 Self-check (every persona, run first)
-- One row that shows who you are, your groups and what the views let you see. Screenshot it.
-- Expected:            regions_seen        sample_email   profit_visible  company_wide_rows
--   Data Engineer      all 7               clear          true            > 0
--   Executive          all 7               ***MASKED***   true            > 0
--   Analyst            all 7               ***MASKED***   false           > 0
--   Regional manager   North West          ***MASKED***   true            0
SELECT
  current_user() AS me,
  is_account_group_member('Data Engineers') AS engineer,
  is_account_group_member('Admins') AS admin,
  is_account_group_member('Executives') AS executive,
  is_account_group_member('Analysts') AS analyst,
  is_account_group_member('Regional Managers') AS regional_manager,
  (SELECT array_join(sort_array(collect_set(`Region`)), ', ') FROM gold.v_sales_monthly_region) AS regions_seen,
  (SELECT min(`Email`) FROM gold.v_customers) AS sample_email,
  (SELECT count(`Profit`) > 0 FROM gold.v_sales_monthly_region) AS profit_visible,
  (SELECT count(*) FROM gold.v_product_sales) AS company_wide_rows;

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
