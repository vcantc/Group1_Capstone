# Databricks notebook source
# MAGIC %md
# MAGIC # 02_gold_tests: Gold validation (last task of the job)
# MAGIC No dashboard number is trusted until an independent query reproduces it from Silver (gold_plan.md section 4).
# MAGIC Every result goes to `logging.gold_test_results`; the unit bridge goes to `logging.gold_reconciliation`.
# MAGIC A failed `critical` test fails this task, so the dashboard refresh task after it does not run.
# MAGIC Run it as a data engineer or admin (the secure views filter by region, and these map to ALL).
# MAGIC Parameters: `catalog`, `expect_live` (yes while the Kafka producer runs: freshness becomes critical).

# COMMAND ----------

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

def version_view(name, table, key):
    """Temp view `name` of a Silver SCD2 table with the validity dates Gold gives its versions (vf from, vt to, end exclusive).
    table: Silver table name; key: its business key column."""
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {name} AS
        SELECT *, CASE WHEN row_number() OVER (PARTITION BY {key} ORDER BY __START_AT) = 1 THEN DATE'1900-01-01'
                       ELSE to_date(__START_AT) END AS vf,
               coalesce(to_date(__END_AT), DATE'9999-12-31') AS vt
        FROM silver.{table} WHERE {key} IS NOT NULL""")


version_view("pv", "products", "product_id")
version_view("sv", "stores", "store_id")
version_view("rv", "regions", "region_id")
ASOF = lambda a, d: f"{a}.vf <= {d} AND {d} < {a}.vt"   # the version valid on date d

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
