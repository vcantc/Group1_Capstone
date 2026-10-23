# Databricks notebook source
# MAGIC %md
# MAGIC # Gold views: one dynamic secure view per Gold table
# MAGIC Creates `gold.region_access` (the region-mapping table) and one `gold.v_*` view over every Gold table. Dashboards and the persona tests read only these views, never the Gold tables.
# MAGIC
# MAGIC Run as a Job task after `gold_batch` and `gold_realtime`, before `02_gold_tests`. Job parameters: `catalog`, and optionally `regional_manager` / `regional_manager_region` to map one test user to a region. Run it as a Data Engineer or Admin: the views run with the rights of their owner, so the owner must be able to read every Gold table.
# MAGIC
# MAGIC The views are plain views, not pipeline tables. A materialized view stores its rows once for the pipeline owner, so it cannot change per viewer. A view runs its filter every time it is queried, as the person who queries it. Run this notebook again only when a Gold table gains or loses a column.
# MAGIC
# MAGIC | Rule | Who | What they get |
# MAGIC |---|---|---|
# MAGIC | Personal data (PII) | `Data Engineers`, `Admins` | Clear values. Everyone else sees `***MASKED***` (a masked date is empty) |
# MAGIC | Financial data (cost, profit, margin) | `Data Engineers`, `Admins`, `Executives`, `Regional Managers` | Clear values. Everyone else, `Analysts` included, sees an empty value |
# MAGIC | Region rows | `Data Engineers`, `Admins`, `Executives`, `Analysts` | Every region |
# MAGIC | Region rows | Anyone else | Only the regions mapped to them, or to a group they belong to, in `gold.region_access` |
# MAGIC | Company-wide tables (no region column) | Same as "every region" | Every row. A regional manager gets no rows, because a company total would show the other regions |
# MAGIC
# MAGIC Every view joins its dimensions on the surrogate key, so a fact row gets the dimension version that was valid on its own date and a view has exactly as many rows as its table (before the region filter). The views also carry the names a dashboard needs (product, brand, store, city, region), so a dashboard query never has to join two views on a name.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC `GROUPS` are the account groups of the five personas, exactly as they are named in the workspace. `REGION_GROUPS` maps the region groups to the `sales_region` they may see.

# COMMAND ----------

dbutils.widgets.text("catalog", "capstone_ws", "Catalog")
dbutils.widgets.text("regional_manager", "", "Test user to map to a region (email, optional)")
dbutils.widgets.text("regional_manager_region", "North West", "Region of that test user")
dbutils.widgets.dropdown("apply_grants", "yes", ["yes", "no"], "Grant SELECT on the views to the reader groups")

CATALOG = dbutils.widgets.get("catalog").strip()
G = f"{CATALOG}.gold"

GROUPS = {
    "engineers": "Data Engineers",
    "admins": "Admins",
    "executives": "Executives",
    "analysts": "Analysts",
    "regional_managers": "Regional Managers",
}
REGION_GROUPS = {
    "north_west": "North West",
    "central_west": "Central West",
}
READERS = [GROUPS["executives"], GROUPS["analysts"], GROUPS["regional_managers"]]

# COMMAND ----------

# MAGIC %md
# MAGIC ## The rules as SQL
# MAGIC Every view uses these snippets, so a rule has one definition. `is_account_group_member` checks the account group of the person running the query.

# COMMAND ----------

def member(*groups):
    return "(" + " OR ".join(f"is_account_group_member('{g}')" for g in groups) + ")"


FULL_ACCESS = member(GROUPS["engineers"], GROUPS["admins"])
ALL_REGIONS = member(GROUPS["engineers"], GROUPS["admins"], GROUPS["executives"], GROUPS["analysts"])
FINANCIAL = member(GROUPS["engineers"], GROUPS["admins"], GROUPS["executives"], GROUPS["regional_managers"])


def region_allowed(column):
    """Row predicate: the viewer sees every region, or `column` is mapped to them or to one of their groups."""
    return (
        f"({ALL_REGIONS} OR {column} IN (SELECT sales_region FROM {G}.region_access "
        f"WHERE principal = current_user() OR is_account_group_member(principal)))"
    )


def fin(column, name):
    """A financial column: empty for viewers who may not see cost and profit."""
    return f"CASE WHEN {FINANCIAL} THEN {column} END AS `{name}`"


def pii(column, name):
    """A personal-data column: masked for everyone except engineers and admins."""
    return f"CASE WHEN {FULL_ACCESS} THEN CAST({column} AS STRING) ELSE '***MASKED***' END AS `{name}`"


def pii_date(column, name):
    return f"CASE WHEN {FULL_ACCESS} THEN {column} END AS `{name}`"

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold.region_access
# MAGIC The region-mapping table behind the row filter: one row per principal (a user email or an account group) and region it may see. The region groups are added every run. The widget adds one test user, for the persona test of a regional manager.
# MAGIC
# MAGIC Only engineers and admins should read this table. The views read it with the rights of their owner, so nobody else needs access to it.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {G}.region_access (
  principal STRING NOT NULL COMMENT 'User email or account group name',
  sales_region STRING NOT NULL COMMENT 'A sales_region of gold.dim_region'
) COMMENT 'Region-mapping table for the row filter of the gold.v_* views. Grain: one row per principal and region. Owner: Gold team.'
""")

mappings = list(REGION_GROUPS.items())
user = dbutils.widgets.get("regional_manager").strip()
if user:
    mappings.append((user, dbutils.widgets.get("regional_manager_region").strip()))

(spark.createDataFrame(mappings, "principal string, sales_region string")
      .createOrReplaceTempView("new_region_access"))
spark.sql(f"""
MERGE INTO {G}.region_access t
USING new_region_access s
ON t.principal = s.principal AND t.sales_region = s.sales_region
WHEN NOT MATCHED THEN INSERT *
""")

unknown = spark.sql(f"""
SELECT DISTINCT a.sales_region FROM {G}.region_access a
LEFT ANTI JOIN {G}.dim_region r ON a.sales_region = r.sales_region
""").collect()
if unknown:
    print("Warning: regions in region_access that dim_region does not know:", [r[0] for r in unknown])
display(spark.table(f"{G}.region_access"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The views
# MAGIC | View | Gold table | Rows a regional manager sees |
# MAGIC |---|---|---|
# MAGIC | `v_date` | `dim_date` | all |
# MAGIC | `v_regions` | `dim_region` | own region |
# MAGIC | `v_stores` | `dim_store` | own region (region of the store today) |
# MAGIC | `v_products` | `dim_product` | all |
# MAGIC | `v_promotions` | `dim_promotion` | own region and all-region promotions |
# MAGIC | `v_customers` | `dim_customer` | all, PII masked |
# MAGIC | `v_sales` | `fact_sales` | own region |
# MAGIC | `v_returns` | `fact_returns` | own region |
# MAGIC | `v_online_orders` | `fact_online_orders` | own region |
# MAGIC | `v_inventory_events` | `fact_inventory_events` | own region (region of the store today) |
# MAGIC | `v_sales_monthly_region` | `agg_sales_monthly_region` | own region |
# MAGIC | `v_sales_daily_store` | `agg_sales_daily_store` | own region |
# MAGIC | `v_store_sales` | `agg_store_sales` | own region |
# MAGIC | `v_returns_monthly` | `agg_returns_monthly` | own region |
# MAGIC | `v_sales_monthly_category` | `agg_sales_monthly_category` | none |
# MAGIC | `v_product_sales` | `agg_product_sales` | none |
# MAGIC | `v_returns_by_reason` | `agg_returns_by_reason` | none |
# MAGIC | `v_customer_summary` | `agg_customer_summary` | none |
# MAGIC | `v_loyalty_mix` | `agg_loyalty_mix` | none |
# MAGIC | `v_orders_per_minute` | `agg_orders_per_minute` | none |
# MAGIC | `v_payment_mix_minute` | `agg_payment_mix_minute` | none |
# MAGIC | `v_metric_definitions` | `metric_definitions` | all |
# MAGIC
# MAGIC Column names are business names (`Net Sales`, not `net_sales`). Keys keep a readable name (`Sales Key`) so two views can still be joined on the surrogate key.

# COMMAND ----------

# Each entry: view name, Gold tables it needs, comment, SELECT statement.
VIEWS = []


def view(name, tables, comment, sql):
    VIEWS.append((name, tables, comment, sql))

# COMMAND ----------

# Dimensions

view("v_date", ["dim_date"], "Calendar, one row per date.", f"""
SELECT date_key AS `Date Key`, `date` AS `Date`, year AS `Year`, quarter AS `Quarter`, month AS `Month Number`,
       month_name AS `Month Name`, year_month AS `Month`, day_name AS `Day Name`, is_weekend AS `Weekend`
FROM {G}.dim_date
""")

view("v_regions", ["dim_region"], "Sales districts and regions, one row per version. Region filter.", f"""
SELECT region_key AS `Region Key`, region_id AS `Region ID`, sales_district AS `District`, sales_region AS `Region`,
       effective_from AS `Valid From`, effective_to AS `Valid To`, is_current AS `Current`
FROM {G}.dim_region
WHERE {region_allowed("sales_region")}
""")

view("v_stores", ["dim_store", "dim_region"], "Stores with their current region, one row per version. Region filter.", f"""
SELECT s.store_key AS `Store Key`, s.store_id AS `Store ID`, s.store_name AS `Store`, s.store_type AS `Store Type`,
       s.store_street_address AS `Address`, s.store_city AS `City`, s.store_state AS `State`, s.store_country AS `Country`,
       s.store_phone AS `Phone`, s.first_opened_date AS `First Opened`, s.last_remodel_date AS `Last Remodel`,
       s.total_sqft AS `Total Sqft`, s.grocery_sqft AS `Grocery Sqft`, r.sales_district AS `District`, r.sales_region AS `Region`,
       s.effective_from AS `Valid From`, s.effective_to AS `Valid To`, s.is_current AS `Current`
FROM {G}.dim_store s
LEFT JOIN {G}.dim_region r ON s.region_id = r.region_id AND r.is_current
WHERE {region_allowed("r.sales_region")}
""")

view("v_products", ["dim_product"], "Products, one row per version. Unit Cost is financial.", f"""
SELECT product_key AS `Product Key`, product_id AS `Product ID`, product_name AS `Product`, product_brand AS `Brand`,
       product_sku AS `SKU`, product_category AS `Category`, retail_price AS `Retail Price`, {fin("unit_cost", "Unit Cost")},
       weight AS `Weight`, is_recyclable AS `Recyclable`, is_low_fat AS `Low Fat`,
       effective_from AS `Valid From`, effective_to AS `Valid To`, is_current AS `Current`
FROM {G}.dim_product
""")

view("v_promotions", ["dim_promotion"], "Promotions, one row per version. An empty Region means all regions. Region filter.", f"""
SELECT promotion_key AS `Promotion Key`, promotion_id AS `Promotion ID`, promotion_name AS `Promotion`,
       promotion_type AS `Promotion Type`, discount_pct AS `Discount %`, start_date AS `Start Date`, end_date AS `End Date`,
       product_brand AS `Brand`, sales_region AS `Region`,
       effective_from AS `Valid From`, effective_to AS `Valid To`, is_current AS `Current`
FROM {G}.dim_promotion
WHERE sales_region IS NULL OR {region_allowed("sales_region")}
""")

view("v_customers", ["dim_customer"], "Customers, one row per version. PII masked except for engineers and admins.", f"""
SELECT customer_key AS `Customer Key`, customer_id AS `Customer ID`, {pii("customer_acct_num", "Account Number")},
       {pii("first_name", "First Name")}, {pii("last_name", "Last Name")}, {pii("customer_address", "Address")},
       customer_city AS `City`, customer_state_province AS `State Province`, {pii("customer_postal_code", "Postal Code")},
       customer_country AS `Country`, {pii_date("birthdate", "Birthdate")}, marital_status AS `Marital Status`,
       yearly_income AS `Yearly Income`, gender AS `Gender`, total_children AS `Total Children`,
       num_children_at_home AS `Children at Home`, education AS `Education`, acct_open_date AS `Account Opened`,
       member_card AS `Member Card`, occupation AS `Occupation`, homeowner AS `Homeowner`,
       {pii("email", "Email")}, {pii("phone", "Phone")},
       effective_from AS `Valid From`, effective_to AS `Valid To`, is_current AS `Current`
FROM {G}.dim_customer
""")

# COMMAND ----------

# Facts: the dimension names are joined on the surrogate key, so each row keeps the version valid on its date

view("v_sales", ["fact_sales", "dim_date", "dim_region", "dim_store", "dim_product", "dim_customer", "dim_promotion"],
     "Every product line sold, store and online, with its names. Region filter. Cost and Profit are financial.", f"""
SELECT f.sales_key AS `Sales Key`, d.`date` AS `Date`, d.year AS `Year`, d.year_month AS `Month`,
       f.sale_ts AS `Sale Time`, f.sales_channel AS `Channel`, f.sale_type AS `Sale Type`,
       r.sales_region AS `Region`, r.sales_district AS `District`, s.store_name AS `Store`, s.store_city AS `City`,
       p.product_name AS `Product`, p.product_brand AS `Brand`, p.product_category AS `Category`,
       c.customer_id AS `Customer ID`, pr.promotion_name AS `Promotion`,
       f.txn_id AS `Transaction ID`, f.order_id AS `Order ID`, f.event_id AS `Event ID`,
       f.quantity AS `Units`, f.unit_price AS `Unit Price`, {fin("f.unit_cost", "Unit Cost")},
       f.gross_sales AS `Gross Sales`, f.discount_amount AS `Discount`, f.net_sales AS `Net Sales`,
       {fin("f.cost_amount", "Cost")}, {fin("f.profit", "Profit")}
FROM {G}.fact_sales f
LEFT JOIN {G}.dim_date d ON f.date_key = d.date_key
LEFT JOIN {G}.dim_region r ON f.region_key = r.region_key
LEFT JOIN {G}.dim_store s ON f.store_key = s.store_key
LEFT JOIN {G}.dim_product p ON f.product_key = p.product_key
LEFT JOIN {G}.dim_customer c ON f.customer_key = c.customer_key
LEFT JOIN {G}.dim_promotion pr ON f.promotion_key = pr.promotion_key
WHERE {region_allowed("r.sales_region")}
""")

view("v_returns", ["fact_returns", "dim_date", "dim_region", "dim_store", "dim_product"],
     "Every return line with its names. Region filter. Return Cost is financial.", f"""
SELECT f.return_key AS `Return Key`, d.`date` AS `Date`, d.year AS `Year`, d.year_month AS `Month`,
       r.sales_region AS `Region`, r.sales_district AS `District`, s.store_name AS `Store`, s.store_city AS `City`,
       p.product_name AS `Product`, p.product_brand AS `Brand`, p.product_category AS `Category`,
       f.return_reason AS `Reason`, f.quantity AS `Returned Units`, f.return_value AS `Return Value`,
       {fin("f.return_cost", "Return Cost")}
FROM {G}.fact_returns f
LEFT JOIN {G}.dim_date d ON f.date_key = d.date_key
LEFT JOIN {G}.dim_region r ON f.region_key = r.region_key
LEFT JOIN {G}.dim_store s ON f.store_key = s.store_key
LEFT JOIN {G}.dim_product p ON f.product_key = p.product_key
WHERE {region_allowed("r.sales_region")}
""")

view("v_online_orders", ["fact_online_orders", "dim_region", "dim_store", "dim_product", "dim_customer"],
     "Online order events with their names, amounts as sent. Region filter.", f"""
SELECT f.order_event_key AS `Order Event Key`, f.event_id AS `Event ID`, f.order_id AS `Order ID`,
       f.event_type AS `Event Type`, f.is_cancelled AS `Cancelled`, f.event_ts AS `Event Time`, f.event_minute AS `Minute`,
       to_date(f.event_ts) AS `Date`, f.payment_method AS `Payment Method`,
       r.sales_region AS `Region`, s.store_name AS `Store`, s.store_city AS `City`,
       p.product_name AS `Product`, p.product_brand AS `Brand`, p.product_category AS `Category`,
       c.customer_id AS `Customer ID`,
       f.quantity AS `Units`, f.unit_price AS `Unit Price`, f.discount_amount AS `Discount`, f.order_amount AS `Order Amount`,
       CASE WHEN f.is_cancelled THEN -f.order_amount ELSE f.order_amount END AS `Net Amount`
FROM {G}.fact_online_orders f
LEFT JOIN {G}.dim_region r ON f.region_key = r.region_key
LEFT JOIN {G}.dim_store s ON f.store_key = s.store_key
LEFT JOIN {G}.dim_product p ON f.product_key = p.product_key
LEFT JOIN {G}.dim_customer c ON f.customer_key = c.customer_key
WHERE {region_allowed("r.sales_region")}
""")

view("v_inventory_events", ["fact_inventory_events", "dim_store", "dim_region", "dim_product"],
     "Store inventory movements with their names. Region filter on the current region of the store.", f"""
SELECT f.inventory_event_key AS `Inventory Event Key`, f.event_id AS `Event ID`, f.event_ts AS `Event Time`,
       to_date(f.event_ts) AS `Date`, r.sales_region AS `Region`, s.store_name AS `Store`, s.store_city AS `City`,
       p.product_name AS `Product`, p.product_category AS `Category`,
       f.event_type AS `Event Type`, f.quantity_change AS `Quantity Change`, f.reason_code AS `Reason Code`
FROM {G}.fact_inventory_events f
LEFT JOIN {G}.dim_store s ON f.store_key = s.store_key
LEFT JOIN {G}.dim_region r ON s.region_id = r.region_id AND r.is_current
LEFT JOIN {G}.dim_product p ON f.product_key = p.product_key
WHERE {region_allowed("r.sales_region")}
""")

# COMMAND ----------

# Business tables with a region column: filtered by region

view("v_sales_monthly_region", ["agg_sales_monthly_region"],
     "Revenue, profit, margin and growth by month, region and channel. Region filter.", f"""
SELECT year_month AS `Month`, sales_region AS `Region`, sales_channel AS `Channel`, quantity AS `Units`,
       gross_sales AS `Gross Sales`, discount_amount AS `Discount`, net_sales AS `Net Sales`,
       {fin("cost_amount", "Cost")}, {fin("profit", "Profit")}, {fin("margin_pct", "Margin %")}, growth_pct AS `Growth %`
FROM {G}.agg_sales_monthly_region
WHERE {region_allowed("sales_region")}
""")

view("v_sales_daily_store", ["agg_sales_daily_store", "dim_date", "dim_store"],
     "Daily store performance. Region filter.", f"""
SELECT d.`date` AS `Date`, s.store_name AS `Store`, s.store_city AS `City`, a.sales_region AS `Region`,
       a.quantity AS `Units`, a.net_sales AS `Net Sales`, {fin("a.profit", "Profit")}
FROM {G}.agg_sales_daily_store a
LEFT JOIN {G}.dim_date d ON a.date_key = d.date_key
LEFT JOIN {G}.dim_store s ON a.store_key = s.store_key
WHERE {region_allowed("a.sales_region")}
""")

view("v_store_sales", ["agg_store_sales", "dim_store"],
     "Top stores per year; Rank is the company-wide rank. Region filter.", f"""
SELECT a.year AS `Year`, s.store_name AS `Store`, s.store_city AS `City`, a.sales_region AS `Region`,
       a.quantity AS `Units`, a.net_sales AS `Net Sales`, {fin("a.profit", "Profit")}, a.rank_in_year AS `Rank`
FROM {G}.agg_store_sales a
LEFT JOIN {G}.dim_store s ON a.store_key = s.store_key
WHERE {region_allowed("a.sales_region")}
""")

view("v_returns_monthly", ["agg_returns_monthly"],
     "Return rate and return value against sales by month, region and category. Region filter.", f"""
SELECT year_month AS `Month`, sales_region AS `Region`, product_category AS `Category`,
       return_qty AS `Returned Units`, return_value AS `Return Value`, sold_qty AS `Sold Units`,
       return_rate_pct AS `Return Rate %`, return_value_pct AS `Return Value %`
FROM {G}.agg_returns_monthly
WHERE {region_allowed("sales_region")}
""")

# COMMAND ----------

# Company-wide business tables: no region column, so only viewers who see every region get rows

view("v_sales_monthly_category", ["agg_sales_monthly_category"],
     "Profit by month, product category and channel. Company-wide.", f"""
SELECT year_month AS `Month`, product_category AS `Category`, sales_channel AS `Channel`, quantity AS `Units`,
       gross_sales AS `Gross Sales`, discount_amount AS `Discount`, net_sales AS `Net Sales`,
       {fin("cost_amount", "Cost")}, {fin("profit", "Profit")}, {fin("margin_pct", "Margin %")}, growth_pct AS `Growth %`
FROM {G}.agg_sales_monthly_category
WHERE {ALL_REGIONS}
""")

view("v_product_sales", ["agg_product_sales", "dim_product"], "Top products per year. Company-wide.", f"""
SELECT a.year AS `Year`, p.product_name AS `Product`, p.product_brand AS `Brand`, p.product_category AS `Category`,
       a.quantity AS `Units`, a.net_sales AS `Net Sales`, {fin("a.profit", "Profit")}, a.rank_in_year AS `Rank`
FROM {G}.agg_product_sales a
LEFT JOIN {G}.dim_product p ON a.product_key = p.product_key
WHERE {ALL_REGIONS}
""")

view("v_returns_by_reason", ["agg_returns_by_reason"], "Returns by month, reason and category. Company-wide.", f"""
SELECT year_month AS `Month`, return_reason AS `Reason`, product_category AS `Category`,
       return_qty AS `Returned Units`, return_value AS `Return Value`
FROM {G}.agg_returns_by_reason
WHERE {ALL_REGIONS}
""")

view("v_customer_summary", ["agg_customer_summary"], "Purchase behavior per customer. Company-wide.", f"""
SELECT customer_id AS `Customer ID`, member_card AS `Member Card`, first_purchase_date AS `First Purchase`,
       last_purchase_date AS `Last Purchase`, purchase_days AS `Purchase Days`, lifetime_net_sales AS `Lifetime Net Sales`,
       avg_basket_value AS `Average Basket`, is_repeat_customer AS `Repeat Customer`
FROM {G}.agg_customer_summary
WHERE {ALL_REGIONS}
""")

view("v_loyalty_mix", ["agg_loyalty_mix"], "Customers and sales by loyalty card. Company-wide.", f"""
SELECT member_card AS `Member Card`, customers AS `Customers`, net_sales AS `Net Sales`, avg_basket_value AS `Average Basket`
FROM {G}.agg_loyalty_mix
WHERE {ALL_REGIONS}
""")

view("v_orders_per_minute", ["agg_orders_per_minute"], "Online orders, revenue and active customers per minute. Company-wide.", f"""
SELECT event_minute AS `Minute`, orders_placed AS `Orders`, order_lines AS `Order Lines`,
       orders_cancelled AS `Cancelled Orders`, revenue AS `Revenue`, active_customers AS `Active Customers`,
       latest_event_ts AS `Latest Event`
FROM {G}.agg_orders_per_minute
WHERE {ALL_REGIONS}
""")

view("v_payment_mix_minute", ["agg_payment_mix_minute"], "Online orders and revenue by payment method per minute. Company-wide.", f"""
SELECT event_minute AS `Minute`, payment_method AS `Payment Method`, orders AS `Orders`, revenue AS `Revenue`
FROM {G}.agg_payment_mix_minute
WHERE {ALL_REGIONS}
""")

view("v_metric_definitions", ["metric_definitions"], "The one business definition of every KPI.", f"""
SELECT metric_name AS `Metric`, business_definition AS `Definition`, formula AS `Formula`, grain AS `Grain`,
       owner AS `Owner`, source_table AS `Source Table`
FROM {G}.metric_definitions
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the views
# MAGIC A view whose Gold table does not exist yet is skipped with a message (for example the real-time views before `gold_realtime` has run). Run the notebook again afterwards.

# COMMAND ----------

existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN {G}").collect()}
created, skipped = [], []
for name, tables, comment, sql in VIEWS:
    missing = [t for t in tables if t not in existing]
    if missing:
        skipped.append((name, missing))
        continue
    text = f"Secure business view over gold.{tables[0]}: masks and the region filter applied. {comment} Owner: Gold team."
    spark.sql(f"CREATE OR REPLACE VIEW {G}.{name} COMMENT '{text}' AS {sql}")
    created.append(name)

print(f"Created {len(created)} views:", created)
for name, missing in skipped:
    print(f"Skipped {name}: missing {missing}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grants
# MAGIC Requirement 66: the reader groups read approved Gold data only, which is these views. They get `USE CATALOG`, `USE SCHEMA` and `SELECT` on each view, and nothing on the Gold tables or `region_access`. Engineers and admins keep their access to the tables from the governance script.

# COMMAND ----------

if dbutils.widgets.get("apply_grants") == "yes":
    for group in READERS:
        spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{group}`")
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA {G} TO `{group}`")
        for name in created:
            spark.sql(f"GRANT SELECT ON VIEW {G}.{name} TO `{group}`")
    print("Granted SELECT on", len(created), "views to", READERS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check
# MAGIC Run as an engineer or admin, every view must return as many rows as its Gold table, because a view only joins on unique surrogate keys and the region filter lets these groups see everything. A difference means a join added or lost rows.

# COMMAND ----------

rows = []
for name, tables, _, _ in VIEWS:
    if name in created:
        in_table = spark.table(f"{G}.{tables[0]}").count()
        in_view = spark.table(f"{G}.{name}").count()
        rows.append((name, tables[0], in_table, in_view, in_table == in_view))
check = spark.createDataFrame(rows, "view string, gold_table string, table_rows long, view_rows long, same boolean")
display(check)

viewer_sees_all = spark.sql(f"SELECT {ALL_REGIONS}").first()[0]
broken = [r.view for r in check.collect() if not r.same]
if viewer_sees_all and broken:
    raise AssertionError(f"Row counts differ between view and table: {broken}")
