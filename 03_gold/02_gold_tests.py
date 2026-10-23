# Databricks notebook source
# MAGIC %md
# MAGIC # Gold tests: no dashboard number is trusted until a second query reproduces it
# MAGIC Run as the last Job task, after `gold_batch`, `gold_realtime` and `gold_governance`. Job parameters: `catalog`, and `expect_live` (yes while the Kafka producer runs, then the freshness tests are critical).
# MAGIC
# MAGIC Every result goes to `logging.gold_test_results`, which the governance dashboard reads. The reconciliation bridge goes to `logging.gold_reconciliation`.
# MAGIC
# MAGIC | Severity | Effect |
# MAGIC |---|---|
# MAGIC | `critical` | The task fails, so the dashboard refresh after it does not run |
# MAGIC | `warn` | Recorded only |
# MAGIC
# MAGIC Run it as a Data Engineer or Admin. The views filter by region and those groups see every region.
# MAGIC
# MAGIC | Group | What it checks |
# MAGIC |---|---|
# MAGIC | A | Keys: unique, none lost, every fact row joins the dimension version valid on its date |
# MAGIC | B | Row counts and the Bronze to Gold unit bridge |
# MAGIC | C | Measures: net sales, profit, signs, gross sales recomputed from Silver |
# MAGIC | D | Every business table ties out to its fact |
# MAGIC | E | No defects leak into Gold, and the real-time tables are fresh |

# COMMAND ----------

import uuid
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "capstone_ws", "Catalog")
dbutils.widgets.dropdown("expect_live", "no", ["no", "yes"], "Producer running (freshness critical)")

CATALOG = dbutils.widgets.get("catalog").strip()
EXPECT_LIVE = dbutils.widgets.get("expect_live") == "yes"
RUN_TS = datetime.now(timezone.utc)
RUN_ID = RUN_TS.strftime("%Y%m%d%H%M%S") + "_" + uuid.uuid4().hex[:6]
spark.sql(f"USE CATALOG {CATALOG}")

results = []


def scalar(sql):
    return spark.sql(sql).first()[0]


def record(test_id, category, name, severity, expected, actual, passed, difference=None):
    results.append((
        test_id, category, name, severity, "PASS" if passed else "FAIL",
        None if expected is None else str(expected), None if actual is None else str(actual),
        None if difference is None else float(difference), RUN_TS, RUN_ID,
    ))


def expect_zero(test_id, category, name, sql, severity="critical"):
    """`sql` returns the number of bad rows."""
    n = scalar(sql) or 0
    record(test_id, category, name, severity, 0, n, n == 0, n)


def expect_equal(test_id, category, name, expected_sql, actual_sql, tolerance=0, severity="critical"):
    expected, actual = scalar(expected_sql), scalar(actual_sql)
    difference = None if expected is None or actual is None else abs(float(expected) - float(actual))
    record(test_id, category, name, severity, expected, actual, difference is not None and difference <= tolerance, difference)

# COMMAND ----------

# MAGIC %md ## A. Keys and grain

# COMMAND ----------

DIMENSIONS = {
    "dim_date": "date_key",
    "dim_region": "region_key",
    "dim_store": "store_key",
    "dim_product": "product_key",
    "dim_promotion": "promotion_key",
    "dim_customer": "customer_key",
}
for dim, k in DIMENSIONS.items():
    expect_zero("A1", "keys", f"{dim}.{k} unique and not null",
                f"SELECT count(*) - count(DISTINCT {k}) + count_if({k} IS NULL) FROM gold.{dim}")

FACTS = {
    "fact_sales": "sales_key",
    "fact_returns": "return_key",
    "fact_online_orders": "order_event_key",
    "fact_inventory_events": "inventory_event_key",
}
for fact, k in FACTS.items():
    expect_zero("A2", "keys", f"{fact}.{k} unique", f"SELECT count(*) - count(DISTINCT {k}) FROM gold.{fact}")

# Silver quarantines rows with unknown keys, so a NULL key in Gold means a join was lost.
# promotion_key is the exception: a sale without a promotion has none.
FACT_KEYS = {
    "fact_sales": ["date_key", "customer_key", "product_key", "store_key", "region_key", "promotion_key"],
    "fact_returns": ["date_key", "product_key", "store_key", "region_key"],
    "fact_online_orders": ["date_key", "customer_key", "product_key", "store_key", "region_key"],
    "fact_inventory_events": ["date_key", "product_key", "store_key"],
}
DIMENSION_OF = {k: dim for dim, k in DIMENSIONS.items()}
for fact, keys in FACT_KEYS.items():
    for k in keys:
        if k != "promotion_key":
            expect_zero("A3", "keys", f"{fact}.{k} not NULL", f"SELECT count_if({k} IS NULL) FROM gold.{fact}")
        expect_zero("A3", "keys", f"{fact}.{k} resolves to {DIMENSION_OF[k]}",
                    f"SELECT count(*) FROM gold.{fact} f LEFT ANTI JOIN gold.{DIMENSION_OF[k]} d ON f.{k} = d.{k} WHERE f.{k} IS NOT NULL")

expect_zero("A4", "scd2", "exactly one current row per customer",
            "SELECT count(*) FROM (SELECT customer_id FROM gold.dim_customer GROUP BY customer_id HAVING count_if(is_current) <> 1)")
expect_zero("A4", "scd2", "effective_from < effective_to",
            "SELECT count_if(effective_from >= effective_to) FROM gold.dim_customer")
expect_zero("A4", "scd2", "versions have no gaps or overlaps",
            "SELECT count_if(next_from IS NOT NULL AND next_from <> effective_to) FROM (SELECT effective_to, "
            "lead(effective_from) OVER (PARTITION BY customer_id ORDER BY effective_from) AS next_from FROM gold.dim_customer)")
expect_zero("A5", "scd2", "every sale joins the customer version valid on its date",
            "SELECT count(*) FROM gold.fact_sales f JOIN gold.dim_customer c USING (customer_key) "
            "WHERE NOT (to_date(f.sale_ts) >= c.effective_from AND to_date(f.sale_ts) < c.effective_to)")
moved = scalar("SELECT count(*) FROM (SELECT customer_id FROM gold.dim_customer GROUP BY customer_id HAVING count(DISTINCT customer_city) > 1)")
record("A5", "scd2", "customers who moved (history to show in the demo)", "warn", "> 0", moved, moved > 0)

# COMMAND ----------

# MAGIC %md ## B. Row counts and the unit bridge
# MAGIC Rows: every Silver row appears once in Gold. A dimension is compared on its current versions, because Gold merges two versions that start on the same day.
# MAGIC
# MAGIC Unit bridge for store sales: Bronze units, minus the units Silver quarantined, minus the exact duplicates Silver removed, equals the Silver units, which equal the Gold units. Online units are signed by cancellation, so Silver is placed minus cancelled.

# COMMAND ----------

expect_equal("B1", "rows", "fact_sales = silver transactions + online_orders",
             "SELECT (SELECT count(*) FROM silver.transactions) + (SELECT count(*) FROM silver.online_orders)",
             "SELECT count(*) FROM gold.fact_sales")
expect_equal("B2", "rows", "fact_returns = silver returns",
             "SELECT count(*) FROM silver.returns", "SELECT count(*) FROM gold.fact_returns")
expect_equal("B2", "rows", "fact_online_orders = silver online_orders",
             "SELECT count(*) FROM silver.online_orders", "SELECT count(*) FROM gold.fact_online_orders",
             severity="critical" if EXPECT_LIVE else "warn")
expect_equal("B2", "rows", "fact_inventory_events = silver inventory_events",
             "SELECT count(*) FROM silver.inventory_events", "SELECT count(*) FROM gold.fact_inventory_events",
             severity="critical" if EXPECT_LIVE else "warn")

CURRENT_ROWS = {
    "dim_region": "regions",
    "dim_store": "stores",
    "dim_product": "products",
    "dim_promotion": "promotions",
    "dim_customer": "customers",
}
for dim, source in CURRENT_ROWS.items():
    expect_equal("B3", "rows", f"{dim} current rows = silver.{source} current rows",
                 f"SELECT count(*) FROM silver.{source} WHERE __END_AT IS NULL",
                 f"SELECT count(*) FROM gold.{dim} WHERE is_current")
expect_equal("B3", "rows", "dim_date = distinct dates in silver.calendar",
             "SELECT count(DISTINCT `date`) FROM silver.calendar", "SELECT count(*) FROM gold.dim_date")

bronze_units = scalar("SELECT sum(try_cast(quantity AS INT)) FROM bronze.bronze_transactions")
quarantined_units = scalar("SELECT sum(try_cast(get_json_object(raw_record, '$.quantity') AS INT)) FROM quarantine.transactions")
silver_units = scalar("SELECT sum(quantity) FROM silver.transactions")
gold_store_units = scalar("SELECT sum(quantity) FROM gold.fact_sales WHERE sales_channel = 'STORE'")
online_silver = scalar("SELECT sum(CASE WHEN event_type = 'ORDER_CANCELLED' THEN -quantity ELSE quantity END) FROM silver.online_orders")
online_gold = scalar("SELECT sum(quantity) FROM gold.fact_sales WHERE sales_channel = 'ONLINE'")
removed = (bronze_units or 0) - (quarantined_units or 0) - (silver_units or 0)

bridge = [
    ("store_units", 1, "bronze", bronze_units, "rows as landed (a quantity that cannot be read counts as 0)"),
    ("store_units", 2, "quarantined", quarantined_units, "rows rejected by the Silver rules, see quarantine.transactions"),
    ("store_units", 3, "duplicates_removed", removed, "exact repeated rows dropped in Silver (the rest of the bridge)"),
    ("store_units", 4, "silver", silver_units, "silver.transactions"),
    ("store_units", 5, "gold", gold_store_units, "gold.fact_sales, store rows"),
    ("online_units", 1, "silver", online_silver, "placed minus cancelled in silver.online_orders"),
    ("online_units", 2, "gold", online_gold, "gold.fact_sales, online rows (signed)"),
]
(
    spark.createDataFrame(
        [(RUN_ID, RUN_TS, metric, step, name, None if units is None else int(units), reason) for metric, step, name, units, reason in bridge],
        "run_id string, run_ts timestamp, metric string, step_order int, step string, units bigint, reason string",
    )
    .write.mode("append").saveAsTable("logging.gold_reconciliation")
)

record("B4", "rows", "store units: silver = gold", "critical", silver_units, gold_store_units,
       silver_units == gold_store_units, abs((silver_units or 0) - (gold_store_units or 0)))
record("B4", "rows", "online units: silver placed - cancelled = gold", "critical", online_silver, online_gold,
       online_silver == online_gold, abs((online_silver or 0) - (online_gold or 0)))
record("B4", "rows", "duplicates removed is not negative", "warn", ">= 0", removed, removed >= 0)

# COMMAND ----------

# MAGIC %md ## C. Measures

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

# Recompute store gross sales from Silver with the product version valid on the sale date.
expect_equal("C5", "measures", "store gross sales recomputed from Silver",
             "SELECT sum(t.quantity * p.product_retail_price) FROM silver.transactions t JOIN ("
             "SELECT *, CASE WHEN row_number() OVER (PARTITION BY product_id ORDER BY __START_AT) = 1 THEN DATE'1900-01-01' "
             "ELSE to_date(__START_AT) END AS valid_from, coalesce(to_date(__END_AT), DATE'9999-12-31') AS valid_to "
             "FROM silver.products) p ON p.product_id = t.product_id AND t.transaction_date >= p.valid_from AND t.transaction_date < p.valid_to",
             "SELECT sum(gross_sales) FROM gold.fact_sales WHERE sales_channel = 'STORE'", tolerance=0.01)

# Gold rebuilds the online net sales from price, quantity and discount. A line that Silver flagged because its
# order_amount does not match those parts differs on purpose, so it is reported as a warning.
ONLINE_DIFFERENT = (
    "FROM gold.fact_sales f JOIN silver.online_orders o USING (event_id) WHERE f.sales_channel = 'ONLINE' "
    "AND abs(f.net_sales - CASE WHEN o.event_type = 'ORDER_CANCELLED' THEN -o.order_amount ELSE o.order_amount END) > 0.01"
)
expect_zero("C6", "measures", "online net_sales = signed order_amount",
            f"SELECT count(*) {ONLINE_DIFFERENT} AND coalesce(o.dq_flags, '') NOT LIKE '%consistency_amount_matches_lines%'")
expect_zero("C6", "measures", "online lines whose order_amount does not match price x quantity - discount",
            f"SELECT count(*) {ONLINE_DIFFERENT}", "warn")

# COMMAND ----------

# MAGIC %md ## D. Aggregate tie-out
# MAGIC Every business table must add up to its fact.

# COMMAND ----------

AGGREGATES = {
    "agg_sales_monthly_region": ["quantity", "gross_sales", "discount_amount", "net_sales", "cost_amount", "profit"],
    "agg_sales_monthly_category": ["quantity", "gross_sales", "discount_amount", "net_sales", "cost_amount", "profit"],
    "agg_sales_daily_store": ["quantity", "net_sales", "profit"],
    "agg_product_sales": ["quantity", "net_sales", "profit"],
    "agg_store_sales": ["quantity", "net_sales", "profit"],
}
for agg, measures in AGGREGATES.items():
    for m in measures:
        expect_equal("D1", "aggregates", f"{agg}.{m} = fact_sales",
                     f"SELECT sum({m}) FROM gold.fact_sales", f"SELECT sum({m}) FROM gold.{agg}", tolerance=0.01)

expect_equal("D2", "aggregates", "agg_returns_monthly.return_qty = fact_returns",
             "SELECT sum(quantity) FROM gold.fact_returns", "SELECT sum(return_qty) FROM gold.agg_returns_monthly")
expect_equal("D2", "aggregates", "agg_returns_by_reason.return_qty = fact_returns",
             "SELECT sum(quantity) FROM gold.fact_returns", "SELECT sum(return_qty) FROM gold.agg_returns_by_reason")
expect_equal("D2", "aggregates", "agg_returns_monthly.sold_qty = fact_sales",
             "SELECT sum(quantity) FROM gold.fact_sales", "SELECT sum(sold_qty) FROM gold.agg_returns_monthly")
expect_zero("D2", "aggregates", "return_rate_pct between 0 and 1",
            "SELECT count_if(NOT (return_rate_pct BETWEEN 0 AND 1)) FROM gold.agg_returns_monthly", "warn")
expect_equal("D3", "aggregates", "orders_placed over all minutes = distinct placed orders",
             "SELECT count(DISTINCT order_id) FROM gold.fact_online_orders WHERE event_type = 'ORDER_PLACED'",
             "SELECT sum(orders_placed) FROM gold.agg_orders_per_minute")
expect_equal("D4", "aggregates", "lifetime_net_sales = customer-attributed net_sales",
             "SELECT sum(net_sales) FROM gold.fact_sales", "SELECT sum(lifetime_net_sales) FROM gold.agg_customer_summary",
             tolerance=0.01)

# COMMAND ----------

# MAGIC %md ## E. Defect leakage and freshness
# MAGIC Silver rejects bad rows. These tests prove none reached Gold. Freshness is critical only while the producer runs.

# COMMAND ----------

expect_zero("E1", "leakage", "no sold line with quantity <= 0",
            "SELECT count_if(sale_type <> 'ORDER_CANCELLED' AND quantity <= 0) FROM gold.fact_sales")
expect_zero("E1", "leakage", "no duplicated txn_id", "SELECT count(txn_id) - count(DISTINCT txn_id) FROM gold.fact_sales")
expect_zero("E1", "leakage", "no duplicated event_id", "SELECT count(event_id) - count(DISTINCT event_id) FROM gold.fact_sales")
expect_zero("E1", "leakage", "no return with quantity <= 0", "SELECT count_if(quantity <= 0) FROM gold.fact_returns")

freshness = "critical" if EXPECT_LIVE else "warn"
for test_id, table, col in (("E2", "fact_online_orders", "event_ts"), ("E3", "agg_orders_per_minute", "latest_event_ts")):
    lag = scalar(f"SELECT timestampdiff(SECOND, max({col}), current_timestamp()) FROM gold.{table}")
    record(test_id, "freshness", f"{table}.{col} within 5 minutes", freshness, "<= 300 s", lag, lag is not None and lag <= 300, lag)

# COMMAND ----------

# MAGIC %md ## Results

# COMMAND ----------

out = spark.createDataFrame(
    results,
    "test_id string, category string, test_name string, severity string, status string, "
    "expected string, actual string, difference double, run_ts timestamp, run_id string",
)
out.write.mode("append").saveAsTable("logging.gold_test_results")
display(out.orderBy("status", "test_id"))

failed = out.where("status = 'FAIL'")
critical = failed.where("severity = 'critical'").count()
dbutils.jobs.taskValues.set("critical_failures", critical)
print(f"Run {RUN_ID}: {out.count()} tests, {failed.count()} failed, {critical} critical")
if critical:
    raise Exception(f"{critical} critical Gold tests failed; see logging.gold_test_results, run_id {RUN_ID}")
