# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_gold_governance: row filter, masks, tags, secure views and grants on Gold
# MAGIC Runs after the Gold pipelines (they own the tables, so policies are applied through secure views `gold.v_*`, the
# MAGIC fallback the spec allows when masks and filters cannot be set on pipeline-managed tables). Safe to run again.
# MAGIC
# MAGIC - `gold.region_access(principal, sales_region)`: who sees which region; `ALL` = every region.
# MAGIC - `gold.region_filter(region)`, `gold.mask_pii(value)`, `gold.mask_financial(value)`.
# MAGIC - `gold.v_*`: business names for the dashboards, with the filter and the masks applied.
# MAGIC
# MAGIC Parameters: `catalog`; optional `regional_manager` (a user or group) and `regional_manager_region` for the persona demo.

# COMMAND ----------

# DBTITLE 1,Cell 2
dbutils.widgets.text("catalog", "capstone_ws", "Catalog")
dbutils.widgets.text("regional_manager", "", "Regional manager user or group (optional)")
dbutils.widgets.text("regional_manager_region", "North West", "Their sales_region")

CATALOG = dbutils.widgets.get("catalog").strip()
G = f"{CATALOG}.gold"

GROUPS = {"engineers": "data_engineers", "analysts": "analysts", "managers": "regional_managers",
          "executives": "executives", "admins": "admins"}
problems = []   # anything the workspace refused, reported at the end


def run(sql, what):
    try:
        spark.sql(sql)
    except Exception as e:
        problems.append(f"{what}: {str(e).splitlines()[0][:200]}")

# COMMAND ----------

# MAGIC %md ## Region mapping and policy functions

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {G}.region_access (principal STRING NOT NULL, sales_region STRING NOT NULL)
COMMENT 'Row-level security mapping: a user or group and the sales_region it may see (ALL = every region). Owner: governance.'
""")

seed = [(GROUPS[g], "ALL") for g in ("engineers", "executives", "admins", "analysts")]
manager = dbutils.widgets.get("regional_manager").strip()
if manager:
    seed.append((manager, dbutils.widgets.get("regional_manager_region").strip()))
spark.createDataFrame(seed, "principal string, sales_region string").createOrReplaceTempView("_region_seed")
spark.sql(f"""
MERGE INTO {G}.region_access t USING _region_seed s
ON t.principal = s.principal AND t.sales_region = s.sales_region
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {G}.region_filter(region STRING) RETURNS BOOLEAN
COMMENT 'TRUE when the current user, or a group they belong to, may see this sales_region (see gold.region_access).'
RETURN EXISTS (SELECT 1 FROM {G}.region_access a
               WHERE (a.sales_region = 'ALL' OR a.sales_region = region)
                 AND (a.principal = current_user() OR is_account_group_member(a.principal)))
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {G}.mask_pii(value STRING) RETURNS STRING
COMMENT 'Personal data in clear only for data engineers and admins; everyone else sees a mask.'
RETURN CASE WHEN is_account_group_member('{GROUPS["engineers"]}') OR is_account_group_member('{GROUPS["admins"]}') THEN value
            WHEN value IS NULL THEN NULL
            ELSE '***MASKED***' END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {G}.mask_financial(value DECIMAL(18,4)) RETURNS DECIMAL(18,4)
COMMENT 'Cost, profit and margin are NULL for analysts.'
RETURN CASE WHEN is_account_group_member('{GROUPS["analysts"]}')
                 AND NOT (is_account_group_member('{GROUPS["engineers"]}') OR is_account_group_member('{GROUPS["admins"]}'))
            THEN NULL ELSE value END
""")

# COMMAND ----------

# MAGIC %md ## Secure views with business names (semantic layer)
# MAGIC Each view: `(name, FROM clause, region column or None, [(expression, business name, kind)])`; kind `pii` or `fin` applies a mask.

# COMMAND ----------

SALES = [("quantity", "Units", None), ("gross_sales", "Gross Sales", None), ("discount_amount", "Discount", None),
         ("net_sales", "Net Sales", None), ("cost_amount", "Cost", "fin"), ("profit", "Profit", "fin"),
         ("margin_pct", "Margin %", "fin"), ("growth_pct", "Growth %", None)]

VIEWS = [
    ("v_sales_monthly_region", "agg_sales_monthly_region", "sales_region",
     [("year_month", "Month", None), ("sales_region", "Region", None), ("sales_channel", "Channel", None), *SALES]),
    ("v_sales_monthly_category", "agg_sales_monthly_category", None,
     [("year_month", "Month", None), ("product_category", "Category", None), ("sales_channel", "Channel", None), *SALES]),
    ("v_sales_daily_store", "agg_sales_daily_store a JOIN dim_store s USING (store_key) JOIN dim_date d USING (date_key)",
     "a.sales_region",
     [("d.date", "Date", None), ("s.store_name", "Store", None), ("s.store_city", "City", None), ("a.sales_region", "Region", None),
      ("a.quantity", "Units", None), ("a.net_sales", "Net Sales", None), ("a.profit", "Profit", "fin")]),
    ("v_store_sales", "agg_store_sales a JOIN dim_store s USING (store_key)", "a.sales_region",
     [("a.year", "Year", None), ("s.store_name", "Store", None), ("s.store_city", "City", None), ("a.sales_region", "Region", None),
      ("a.quantity", "Units", None), ("a.net_sales", "Net Sales", None), ("a.profit", "Profit", "fin"), ("a.rank_in_year", "Rank", None)]),
    ("v_product_sales", "agg_product_sales a JOIN dim_product p USING (product_key)", None,
     [("a.year", "Year", None), ("p.product_name", "Product", None), ("p.product_brand", "Brand", None),
      ("p.product_category", "Category", None), ("a.quantity", "Units", None), ("a.net_sales", "Net Sales", None),
      ("a.profit", "Profit", "fin"), ("a.rank_in_year", "Rank", None)]),
    ("v_returns_monthly", "agg_returns_monthly", "sales_region",
     [("year_month", "Month", None), ("sales_region", "Region", None), ("product_category", "Category", None),
      ("return_qty", "Returned Units", None), ("return_value", "Return Value", None), ("sold_qty", "Sold Units", None),
      ("return_rate_pct", "Return Rate %", None), ("return_value_pct", "Return Value %", None)]),
    ("v_returns_by_reason", "agg_returns_by_reason", None,
     [("year_month", "Month", None), ("return_reason", "Reason", None), ("product_category", "Category", None),
      ("return_qty", "Returned Units", None), ("return_value", "Return Value", None)]),
    ("v_customer_summary", "agg_customer_summary", None,
     [("customer_id", "Customer ID", None), ("member_card", "Member Card", None), ("first_purchase_date", "First Purchase", None),
      ("last_purchase_date", "Last Purchase", None), ("purchase_days", "Purchase Days", None),
      ("lifetime_net_sales", "Lifetime Net Sales", None), ("avg_basket_value", "Average Basket", None),
      ("is_repeat_customer", "Repeat Customer", None)]),
    ("v_loyalty_mix", "agg_loyalty_mix", None,
     [("member_card", "Member Card", None), ("customers", "Customers", None), ("net_sales", "Net Sales", None),
      ("avg_basket_value", "Average Basket", None)]),
    ("v_orders_per_minute", "agg_orders_per_minute", None,
     [("event_minute", "Minute", None), ("orders_placed", "Orders", None), ("order_lines", "Order Lines", None),
      ("orders_cancelled", "Cancelled Orders", None), ("revenue", "Revenue", None),
      ("active_customers", "Active Customers", None), ("latest_event_ts", "Latest Event", None)]),
    ("v_payment_mix_minute", "agg_payment_mix_minute", None,
     [("event_minute", "Minute", None), ("payment_method", "Payment Method", None), ("orders", "Orders", None),
      ("revenue", "Revenue", None)]),
    ("v_online_orders", "fact_online_orders f JOIN dim_region r USING (region_key) JOIN dim_store s USING (store_key)",
     "r.sales_region",
     [("f.event_ts", "Event Time", None), ("f.order_id", "Order ID", None), ("f.event_type", "Event Type", None),
      ("r.sales_region", "Region", None), ("s.store_name", "Store", None), ("f.quantity", "Units", None),
      ("f.order_amount", "Order Amount", None), ("f.payment_method", "Payment Method", None)]),
    ("v_sales", "fact_sales f JOIN dim_date d USING (date_key) JOIN dim_region r USING (region_key) "
                "JOIN dim_store s USING (store_key) JOIN dim_product p USING (product_key)", "r.sales_region",
     [("d.date", "Date", None), ("d.year_month", "Month", None), ("f.sales_channel", "Channel", None),
      ("f.sale_type", "Sale Type", None), ("r.sales_region", "Region", None), ("s.store_name", "Store", None),
      ("p.product_name", "Product", None), ("p.product_category", "Category", None), ("f.quantity", "Units", None),
      ("f.unit_price", "Unit Price", None), ("f.gross_sales", "Gross Sales", None), ("f.discount_amount", "Discount", None),
      ("f.net_sales", "Net Sales", None), ("f.unit_cost", "Unit Cost", "fin"), ("f.cost_amount", "Cost", "fin"),
      ("f.profit", "Profit", "fin")]),
    ("v_customers", "dim_customer", None,
     [("customer_id", "Customer ID", None), ("first_name", "First Name", "pii"), ("last_name", "Last Name", "pii"),
      ("email", "Email", "pii"), ("phone", "Phone", "pii"), ("birthdate", "Birthdate", "pii"),
      ("customer_address", "Address", "pii"), ("customer_postal_code", "Postal Code", "pii"),
      ("customer_city", "City", None), ("customer_state_province", "State", None), ("customer_country", "Country", None),
      ("member_card", "Member Card", None), ("effective_from", "Valid From", None), ("effective_to", "Valid To", None),
      ("is_current", "Is Current", None)]),
]


def column(expr, name, kind):
    if kind == "pii":
        expr = f"{G}.mask_pii(CAST({expr} AS STRING))"
    elif kind == "fin":
        expr = f"{G}.mask_financial({expr})"
    return f"{expr} AS `{name}`"


def qualify(from_clause):
    """Prefix every Gold table in a FROM clause with the catalog and schema."""
    words = from_clause.split()
    return " ".join(f"{G}.{w}" if i in (0,) or words[i - 1] == "JOIN" else w for i, w in enumerate(words))


for name, source, region, cols in VIEWS:
    where = f"WHERE {G}.region_filter({region})" if region else ""
    run(f"CREATE OR REPLACE VIEW {G}.{name} COMMENT 'Secure business view for dashboards: masks and the region filter applied.' "
        f"AS SELECT {', '.join(column(*c) for c in cols)} FROM {qualify(source)} {where}", f"view {name}")
print("views:", [v[0] for v in VIEWS])

# COMMAND ----------

# MAGIC %md ## Governed tags
# MAGIC Tag key `classification`: `PII`, `FINANCIAL`, `INTERNAL`, `PUBLIC`.

# COMMAND ----------

PII_COLUMNS = ["first_name", "last_name", "customer_acct_num", "customer_address", "customer_postal_code", "birthdate", "email", "phone"]
COLUMN_TAGS = ([("dim_customer", c, "PII") for c in PII_COLUMNS]
               + [("dim_product", "unit_cost", "FINANCIAL"), ("fact_sales", "unit_cost", "FINANCIAL"),
                  ("fact_sales", "cost_amount", "FINANCIAL"), ("fact_sales", "profit", "FINANCIAL"),
                  ("fact_returns", "return_cost", "FINANCIAL")]
               + [(t, c, "FINANCIAL") for t in ("agg_sales_monthly_region", "agg_sales_monthly_category")
                  for c in ("cost_amount", "profit", "margin_pct")]
               + [(t, "profit", "FINANCIAL") for t in ("agg_sales_daily_store", "agg_product_sales", "agg_store_sales")])


def tag_column(table, col, value):
    """ALTER TABLE works for managed tables; materialized and streaming tables may need SET TAG ON COLUMN."""
    try:
        spark.sql(f"ALTER TABLE {G}.{table} ALTER COLUMN {col} SET TAGS ('classification' = '{value}')")
    except Exception:
        run(f"SET TAG ON COLUMN {G}.{table}.{col} classification = {value}", f"tag {table}.{col}")


for table, col, value in COLUMN_TAGS:
    tag_column(table, col, value)
run(f"ALTER TABLE {G}.dim_date SET TAGS ('classification' = 'PUBLIC')", "tag dim_date")
run(f"ALTER TABLE {G}.region_access SET TAGS ('classification' = 'INTERNAL')", "tag region_access")
for schema in ("quarantine", "logging"):
    run(f"ALTER SCHEMA {CATALOG}.{schema} SET TAGS ('classification' = 'INTERNAL')", f"tag schema {schema}")

# COMMAND ----------

# MAGIC %md ## Grants
# MAGIC Analysts, regional managers and executives read the secure views only; nothing in bronze, silver or quarantine.
# MAGIC Data engineers get full access to every layer.

# COMMAND ----------

readers = [GROUPS[g] for g in ("analysts", "managers", "executives")]
for group in readers + [GROUPS["engineers"]]:
    run(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{group}`", f"grant catalog to {group}")
    run(f"GRANT USE SCHEMA ON SCHEMA {G} TO `{group}`", f"grant gold schema to {group}")
for group in readers:
    for name, *_ in VIEWS:
        run(f"GRANT SELECT ON VIEW {G}.{name} TO `{group}`", f"grant {name} to {group}")
    run(f"GRANT SELECT ON TABLE {G}.metric_definitions TO `{group}`", f"grant metric_definitions to {group}")
for schema in ("bronze", "silver", "quarantine", "gold", "logging"):
    run(f"GRANT ALL PRIVILEGES ON SCHEMA {CATALOG}.{schema} TO `{GROUPS['engineers']}`", f"grant {schema} to engineers")

# COMMAND ----------

if problems:
    print("Not applied (record each as a blocker in the works / blocked note):")
    for p in problems:
        print(" -", p)
else:
    print("All policies, tags and grants applied.")