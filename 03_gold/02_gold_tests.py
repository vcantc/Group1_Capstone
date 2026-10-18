# Databricks notebook source
# MAGIC %md
# MAGIC # 02_gold_tests: Gold validation (last task of the job)
# MAGIC No dashboard number is trusted until an independent query reproduces it from Silver (gold_plan.md section 4).
# MAGIC Every result goes to `logging.gold_test_results`; the unit bridge goes to `logging.gold_reconciliation`.
# MAGIC A failed `critical` test fails this task, so the dashboard refresh task after it does not run.
# MAGIC Run it as a data engineer or admin (the secure views filter by region, and these map to ALL).
# MAGIC Parameters: `catalog`, `expect_live` (yes while the Kafka producer runs: freshness becomes critical).

# COMMAND ----------

import os
import re
import uuid
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "capstone_db_ws", "Catalog")
dbutils.widgets.dropdown("expect_live", "no", ["no", "yes"], "Producer running (freshness critical)")

CATALOG = dbutils.widgets.get("catalog").strip()
EXPECT_LIVE = dbutils.widgets.get("expect_live") == "yes"
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + uuid.uuid4().hex[:6]
RUN_TS = datetime.now(timezone.utc)
spark.sql(f"USE CATALOG {CATALOG}")

results = []


def scalar(sql):
    return spark.sql(sql).first()[0]


def record(test_id, category, name, severity, expected, actual, passed, difference=None):
    results.append((test_id, category, name, severity, "PASS" if passed else "FAIL",
                    None if expected is None else str(expected), None if actual is None else str(actual),
                    None if difference is None else float(difference), RUN_TS, RUN_ID))


def expect_zero(test_id, category, name, sql, severity="critical"):
    """sql returns a count of bad rows."""
    n = scalar(sql) or 0
    record(test_id, category, name, severity, 0, n, n == 0, n)


def expect_equal(test_id, category, name, expected_sql, actual_sql, tolerance=0, severity="critical"):
    expected, actual = scalar(expected_sql), scalar(actual_sql)
    diff = None if expected is None or actual is None else abs(float(expected) - float(actual))
    record(test_id, category, name, severity, expected, actual, diff is not None and diff <= tolerance, diff)

# COMMAND ----------

# MAGIC %md ## A. Keys and grain

# COMMAND ----------

DIMENSIONS = {"dim_date": "date_key", "dim_region": "region_key", "dim_store": "store_key", "dim_product": "product_key",
              "dim_promotion": "promotion_key", "dim_customer": "customer_key"}
for dim, k in DIMENSIONS.items():
    expect_zero("A1", "keys", f"{dim}.{k} unique and not null",
                f"SELECT count(*) - count(DISTINCT {k}) + count_if({k} IS NULL) FROM gold.{dim}")

for fact, k in {"fact_sales": "sales_key", "fact_returns": "return_key", "fact_online_orders": "event_id"}.items():
    expect_zero("A2", "keys", f"{fact}.{k} unique", f"SELECT count(*) - count(DISTINCT {k}) FROM gold.{fact}")

FACT_KEYS = {"fact_sales": ["date_key", "customer_key", "product_key", "store_key", "region_key", "promotion_key"],
             "fact_returns": ["date_key", "product_key", "store_key", "region_key"],
             "fact_online_orders": ["date_key", "customer_key", "product_key", "store_key", "region_key"]}
DIM_OF = {"date_key": "dim_date", "customer_key": "dim_customer", "product_key": "dim_product", "store_key": "dim_store",
          "region_key": "dim_region", "promotion_key": "dim_promotion"}
for fact, keys in FACT_KEYS.items():
    for k in keys:
        expect_zero("A3", "keys", f"{fact}.{k} resolves to {DIM_OF[k]}",
                    f"SELECT count(*) FROM gold.{fact} f LEFT ANTI JOIN gold.{DIM_OF[k]} d ON f.{k} = d.{k} WHERE f.{k} IS NOT NULL")
        # Silver quarantines unknown keys, so an UNKNOWN (-1) key in Gold means a join was lost
        expect_zero("A3", "keys", f"{fact}.{k} not UNKNOWN", f"SELECT count_if({k} = -1) FROM gold.{fact}")

expect_zero("A4", "scd2", "exactly one current row per customer",
            "SELECT count(*) FROM (SELECT customer_id FROM gold.dim_customer WHERE customer_id IS NOT NULL "
            "GROUP BY customer_id HAVING count_if(is_current) <> 1)")
expect_zero("A4", "scd2", "effective_from < effective_to",
            "SELECT count_if(effective_from >= effective_to) FROM gold.dim_customer WHERE customer_id IS NOT NULL")
expect_zero("A4", "scd2", "versions have no gaps or overlaps",
            "SELECT count_if(next_from IS NOT NULL AND next_from <> effective_to) FROM (SELECT effective_to, "
            "lead(effective_from) OVER (PARTITION BY customer_id ORDER BY effective_from) AS next_from "
            "FROM gold.dim_customer WHERE customer_id IS NOT NULL)")
expect_zero("A5", "scd2", "every sale joins the version valid on its date",
            "SELECT count(*) FROM gold.fact_sales f JOIN gold.dim_customer c USING (customer_key) "
            "WHERE NOT (to_date(f.sale_ts) >= c.effective_from AND to_date(f.sale_ts) < c.effective_to)")
expect_zero("A5", "scd2", "1997-1998 store sales of moved customers keep the original version",
            "SELECT count(*) FROM gold.fact_sales f JOIN gold.dim_customer c USING (customer_key) "
            "WHERE f.sales_channel = 'STORE' AND c.effective_from <> DATE'1900-01-01'")
moved = scalar("SELECT count(*) FROM (SELECT customer_id FROM gold.dim_customer WHERE customer_id IS NOT NULL "
               "GROUP BY customer_id HAVING count(DISTINCT customer_city) > 1)")
record("A5", "scd2", "customers who moved (history to demonstrate)", "warn", "> 0", moved, moved > 0)

# COMMAND ----------

# MAGIC %md ## B. Row-count reconciliation and the unit bridge

# COMMAND ----------

expect_equal("B1", "rows", "fact_sales = silver transactions + online_orders",
             "SELECT (SELECT count(*) FROM silver.transactions) + (SELECT count(*) FROM silver.online_orders)",
             "SELECT count(*) FROM gold.fact_sales")
expect_equal("B2", "rows", "fact_returns = silver returns",
             "SELECT count(*) FROM silver.returns", "SELECT count(*) FROM gold.fact_returns")
expect_equal("B3", "rows", "dim_customer customers = silver customers",
             "SELECT count(DISTINCT customer_id) FROM silver.customers_changes",
             "SELECT count(DISTINCT customer_id) FROM gold.dim_customer WHERE customer_id IS NOT NULL")
# Effective dates are DATEs, so two versions on the same day become one (the later): count days, not timestamps
expect_equal("B3", "rows", "dim_customer versions = silver versions (one per customer and day)",
             "SELECT count(DISTINCT customer_id, to_date(last_modified)) FROM silver.customers_changes",
             "SELECT count(*) FROM gold.dim_customer WHERE customer_id IS NOT NULL")
for dim, source in {"dim_store": "stores", "dim_product": "products", "dim_region": "regions",
                    "dim_promotion": "promotions", "dim_date": "calendar"}.items():
    expect_equal("B4", "rows", f"{dim} = silver.{source} + UNKNOWN",
                 f"SELECT count(*) + 1 FROM silver.{source}", f"SELECT count(*) FROM gold.{dim}")

# Unit bridge for store sales: Bronze units - quarantined units - removed duplicates = Silver units = Gold units
bronze_units = scalar("SELECT sum(try_cast(quantity AS INT)) FROM bronze.bronze_transactions")
quarantined_units = scalar("SELECT sum(try_cast(get_json_object(raw_record, '$.quantity') AS INT)) FROM quarantine.transactions")
silver_units = scalar("SELECT sum(quantity) FROM silver.transactions")
gold_store_units = scalar("SELECT sum(quantity) FROM gold.fact_sales WHERE sales_channel = 'STORE'")
online_silver = scalar("SELECT sum(CASE WHEN event_type = 'ORDER_CANCELLED' THEN -quantity ELSE quantity END) FROM silver.online_orders")
online_gold = scalar("SELECT sum(quantity) FROM gold.fact_sales WHERE sales_channel = 'ONLINE'")
removed = (bronze_units or 0) - (quarantined_units or 0) - (silver_units or 0)
bridge = [("store_units", 1, "bronze", bronze_units, "rows as landed (unparseable quantities count as 0)"),
          ("store_units", 2, "quarantined", quarantined_units, "rows rejected by Silver rules, see quarantine.transactions"),
          ("store_units", 3, "duplicates_removed", removed, "exact repeated rows dropped in Silver (remainder of the bridge)"),
          ("store_units", 4, "silver", silver_units, "silver.transactions"),
          ("store_units", 5, "gold", gold_store_units, "gold.fact_sales store rows"),
          ("online_units", 1, "silver", online_silver, "placed minus cancelled in silver.online_orders"),
          ("online_units", 2, "gold", online_gold, "gold.fact_sales online rows (signed)")]
(spark.createDataFrame([(RUN_ID, RUN_TS, m, s, step, None if v is None else int(v), reason) for m, s, step, v, reason in bridge],
                       "run_id string, run_ts timestamp, metric string, step_order int, step string, units bigint, reason string")
      .write.mode("append").saveAsTable("logging.gold_reconciliation"))
record("B5", "rows", "store units: silver = gold", "critical", silver_units, gold_store_units,
       silver_units == gold_store_units, abs((silver_units or 0) - (gold_store_units or 0)))
record("B5", "rows", "online units: silver placed - cancelled = gold", "critical", online_silver, online_gold,
       online_silver == online_gold, abs((online_silver or 0) - (online_gold or 0)))
record("B5", "rows", "duplicates removed is not negative", "warn", ">= 0", removed, removed >= 0)

# COMMAND ----------

# MAGIC %md ## C. Measure integrity

# COMMAND ----------

expect_zero("C1", "measures", "net_sales = gross_sales - discount_amount",
            "SELECT count_if(net_sales <> gross_sales - discount_amount) FROM gold.fact_sales")
expect_zero("C2", "measures", "profit = net_sales - cost_amount",
            "SELECT count_if(profit <> net_sales - cost_amount) FROM gold.fact_sales")
expect_zero("C3", "measures", "unit_price > 0, unit_cost >= 0, quantity <> 0",
            "SELECT count_if(NOT (unit_price > 0 AND unit_cost >= 0 AND quantity <> 0)) FROM gold.fact_sales")
expect_zero("C3", "measures", "quantity sign matches sale_type",
            "SELECT count_if((sale_type = 'ORDER_CANCELLED') <> (quantity < 0)) FROM gold.fact_sales")
expect_zero("C4", "measures", "store discount between 0 and gross sales",
            "SELECT count_if(NOT (discount_amount BETWEEN 0 AND gross_sales)) FROM gold.fact_sales WHERE sales_channel = 'STORE'")
expect_equal("C5", "measures", "store gross sales recomputed from Silver",
             "SELECT sum(t.quantity * p.product_retail_price) FROM silver.transactions t JOIN silver.products p USING (product_id)",
             "SELECT sum(gross_sales) FROM gold.fact_sales WHERE sales_channel = 'STORE'", tolerance=0.01)
# Lines flagged ord_amount_consistent in Silver were sent with a wrong order_amount; Gold rebuilds net from price,
# quantity and discount, so those rows differ on purpose and are reported as a warning instead.
ONLINE_DIFF = ("FROM gold.fact_sales f JOIN silver.online_orders o USING (event_id) WHERE f.sales_channel = 'ONLINE' "
               "AND abs(f.net_sales - CASE WHEN o.event_type = 'ORDER_CANCELLED' THEN -o.order_amount ELSE o.order_amount END) > 0.01")
expect_zero("C6", "measures", "online net_sales = signed order_amount",
            f"SELECT count(*) {ONLINE_DIFF} AND coalesce(o.dq_flags, '') NOT LIKE '%ord_amount_consistent%'")
expect_zero("C6", "measures", "online lines with a wrong order_amount in the source", f"SELECT count(*) {ONLINE_DIFF}", "warn")
expect_zero("C7", "measures", "row margin outside -100% to 100%",
            "SELECT count_if(net_sales <> 0 AND abs(profit / net_sales) > 1) FROM gold.fact_sales", "warn")

# COMMAND ----------

# MAGIC %md ## D. Aggregate tie-out

# COMMAND ----------

AGG_MEASURES = {"agg_sales_monthly_region": ["quantity", "gross_sales", "discount_amount", "net_sales", "cost_amount", "profit"],
                "agg_sales_monthly_category": ["quantity", "gross_sales", "discount_amount", "net_sales", "cost_amount", "profit"],
                "agg_sales_daily_store": ["quantity", "net_sales", "profit"],
                "agg_product_sales": ["quantity", "net_sales", "profit"],
                "agg_store_sales": ["quantity", "net_sales", "profit"]}
for agg, measures in AGG_MEASURES.items():
    for m in measures:
        expect_equal("D1", "aggregates", f"{agg}.{m} = fact_sales", f"SELECT sum({m}) FROM gold.fact_sales",
                     f"SELECT sum({m}) FROM gold.{agg}", tolerance=0.01)
expect_equal("D2", "aggregates", "agg_returns_monthly.return_qty = fact_returns",
             "SELECT sum(quantity) FROM gold.fact_returns", "SELECT sum(return_qty) FROM gold.agg_returns_monthly")
expect_equal("D2", "aggregates", "agg_returns_monthly.sold_qty = fact_sales",
             "SELECT sum(quantity) FROM gold.fact_sales", "SELECT sum(sold_qty) FROM gold.agg_returns_monthly")
expect_zero("D2", "aggregates", "return_rate_pct between 0 and 1",
            "SELECT count_if(NOT (return_rate_pct BETWEEN 0 AND 1)) FROM gold.agg_returns_monthly")
expect_equal("D3", "aggregates", "orders_placed over all minutes = distinct placed orders",
             "SELECT count(DISTINCT order_id) FROM gold.fact_online_orders WHERE event_type = 'ORDER_PLACED'",
             "SELECT sum(orders_placed) FROM gold.agg_orders_per_minute")
expect_equal("D4", "aggregates", "lifetime_net_sales = customer-attributed net_sales",
             "SELECT sum(net_sales) FROM gold.fact_sales WHERE customer_key <> -1",
             "SELECT sum(lifetime_net_sales) FROM gold.agg_customer_summary", tolerance=0.01)

# COMMAND ----------

# MAGIC %md ## E. Dashboard parity
# MAGIC `gold.dashboard_kpi_registry` lists each KPI, the dashboard dataset file it comes from and an independent
# MAGIC golden query on Silver. The test runs the exact `.sql` file the dashboard uses.

# COMMAND ----------

DASHBOARD_DIR = os.path.join(os.getcwd(), "dashboards")

GOLDEN_NET_SALES = """
WITH s AS (SELECT t.txn_id, t.transaction_date, t.quantity * p.product_retail_price AS gross, p.product_brand, r.sales_region
           FROM silver.transactions t JOIN silver.products p USING (product_id) JOIN silver.stores st USING (store_id)
           LEFT JOIN silver.regions r USING (region_id)),
     d AS (SELECT s.txn_id, max(pr.discount_pct) AS pct FROM s JOIN silver.promotions pr
             ON pr.product_brand = s.product_brand AND s.transaction_date BETWEEN pr.start_date AND pr.end_date
            AND (pr.sales_region IS NULL OR pr.sales_region = s.sales_region)
           GROUP BY s.txn_id)
SELECT (SELECT sum(gross - round(gross * coalesce(pct, 0) / 100, 2)) FROM s LEFT JOIN d USING (txn_id))
     + (SELECT coalesce(sum(CASE WHEN event_type = 'ORDER_CANCELLED' THEN -1 ELSE 1 END
                            * (quantity * unit_price - coalesce(discount_amount, 0))), 0) FROM silver.online_orders)
"""
GOLDEN_GROSS_SALES = """
SELECT (SELECT sum(t.quantity * p.product_retail_price) FROM silver.transactions t JOIN silver.products p USING (product_id))
     + (SELECT coalesce(sum(CASE WHEN event_type = 'ORDER_CANCELLED' THEN -1 ELSE 1 END * quantity * unit_price), 0)
        FROM silver.online_orders)
"""
# (dashboard, kpi, dataset file, column in the dataset, golden SQL on Silver, tolerance in percent, severity)
REGISTRY = [
    ("Sales & Profit", "Net Sales", "sales_profit_by_region.sql", "Net Sales", GOLDEN_NET_SALES, 0.01, "critical"),
    ("Sales & Profit", "Gross Sales", "sales_profit_by_region.sql", "Gross Sales", GOLDEN_GROSS_SALES, 0.01, "critical"),
    ("Sales & Profit", "Net Sales by Category", "sales_profit_by_category.sql", "Net Sales", GOLDEN_NET_SALES, 0.01, "critical"),
    ("Regional Manager", "Net Sales", "regional_manager_sales.sql", "Net Sales", GOLDEN_NET_SALES, 0.01, "critical"),
    ("Returns Analysis", "Returned Units", "returns_monthly.sql", "Returned Units", "SELECT sum(quantity) FROM silver.returns", 0.01, "critical"),
    ("Customer Analytics", "Customers", "customer_loyalty_mix.sql", "Customers",
     "SELECT count(DISTINCT customer_id) FROM silver.customers_changes", 0.01, "critical"),
    # the stream may be a few events behind Silver while the producer runs
    ("Real-Time Orders", "Orders", "realtime_orders_per_minute.sql", "Orders",
     "SELECT count(DISTINCT order_id) FROM silver.online_orders WHERE event_type = 'ORDER_PLACED'", 0.01, "warn"),
]
(spark.createDataFrame([(d, k, f, c, g.strip(), float(t)) for d, k, f, c, g, t, _ in REGISTRY],
                       "dashboard string, kpi string, dashboard_sql_file string, kpi_column string, golden_sql string, tolerance_pct double")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dashboard_kpi_registry"))


def dashboard_sql(file):
    with open(os.path.join(DASHBOARD_DIR, file), encoding="utf8") as f:
        return f.read().strip().rstrip(";")


dashboard_values = {}
for dashboard, kpi, file, col, golden, tol, severity in REGISTRY:
    actual = scalar(f"SELECT sum(`{col}`) FROM ({dashboard_sql(file)})")
    expected = scalar(golden)
    dashboard_values[(file, col)] = actual
    diff_pct = None if actual is None or not expected else abs(float(actual) - float(expected)) / abs(float(expected)) * 100
    record("E1", "dashboards", f"{dashboard} / {kpi} matches Silver", severity, expected, actual,
           diff_pct is not None and diff_pct <= tol, diff_pct)

files = sorted(f for f in os.listdir(DASHBOARD_DIR) if f.endswith(".sql"))
for file in files:
    refs = re.findall(r"\b(?:silver|bronze|quarantine)\.\w+", re.sub(r"--.*", "", dashboard_sql(file)), re.IGNORECASE)
    record("E2", "dashboards", f"{file} reads only gold and logging", "critical", 0, len(refs), not refs, len(refs))

net = {f: dashboard_values[(f, "Net Sales")] for f in ("sales_profit_by_region.sql", "sales_profit_by_category.sql",
                                                       "regional_manager_sales.sql")}
spread = max(float(v or 0) for v in net.values()) - min(float(v or 0) for v in net.values())
record("E3", "dashboards", "Net Sales is the same on every dashboard (all-regions view)", "critical", 0, spread,
       spread <= 0.01, spread)

# COMMAND ----------

# MAGIC %md ## G. Defect leakage and I. Freshness

# COMMAND ----------

expect_zero("G1", "leakage", "no sold line with quantity <= 0",
            "SELECT count_if(sale_type <> 'ORDER_CANCELLED' AND quantity <= 0) FROM gold.fact_sales")
expect_zero("G1", "leakage", "no duplicated txn_id",
            "SELECT count(txn_id) - count(DISTINCT txn_id) FROM gold.fact_sales")
expect_zero("G1", "leakage", "no duplicated event_id",
            "SELECT count(event_id) - count(DISTINCT event_id) FROM gold.fact_sales")
expect_zero("G1", "leakage", "no return with quantity <= 0", "SELECT count_if(quantity <= 0) FROM gold.fact_returns")

freshness = "critical" if EXPECT_LIVE else "warn"
for test_id, table, col in (("I1", "fact_online_orders", "event_ts"), ("I2", "agg_orders_per_minute", "latest_event_ts")):
    lag = scalar(f"SELECT timestampdiff(SECOND, max({col}), current_timestamp()) FROM gold.{table}")
    record(test_id, "freshness", f"{table}.{col} within 5 minutes", freshness, "<= 300 s", lag, lag is not None and lag <= 300, lag)

# COMMAND ----------

# MAGIC %md ## Results

# COMMAND ----------

out = spark.createDataFrame(results, "test_id string, category string, test_name string, severity string, status string, "
                                     "expected string, actual string, difference double, run_ts timestamp, run_id string")
out.write.mode("append").saveAsTable("logging.gold_test_results")
display(out.orderBy("status", "test_id"))

failed = out.where("status = 'FAIL'")
critical = failed.where("severity = 'critical'").count()
dbutils.jobs.taskValues.set("critical_failures", critical)
print(f"Run {RUN_ID}: {out.count()} tests, {failed.count()} failed, {critical} critical")
if critical:
    raise Exception(f"{critical} critical Gold tests failed; see logging.gold_test_results run_id {RUN_ID}")
