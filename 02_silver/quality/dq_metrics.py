# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality metrics: one view over all Silver tables
# MAGIC Run as a Job task after `silver_batch` and `silver_streaming`. Job parameter: `catalog`.
# MAGIC
# MAGIC It creates the view `logging.dq_metrics`, which the governance dashboard reads. The view needs no pipeline of its own: it counts the rows in each `silver.<table>` and `quarantine.<table>`.
# MAGIC
# MAGIC | Column | Meaning |
# MAGIC |---|---|
# MAGIC | `table_name` | The Silver table |
# MAGIC | `kpi`, `rule` | The quality dimension and the rule name, for example `accuracy` and `quantity_positive` |
# MAGIC | `action` | `quarantine` (row removed), `warn` (row kept and flagged) or `drop` (exact duplicate removed) |
# MAGIC | `records_checked` | Rows that reached the rules: the rows in Silver plus the rows in quarantine |
# MAGIC | `records_failed` | Rows that broke the rule |
# MAGIC | `failure_pct` | `records_failed` as a percentage of `records_checked` |
# MAGIC | `run_ts` | When the view was queried |
# MAGIC
# MAGIC A rule only appears when at least one row broke it. For the dimension tables (SCD Type 2) the checked count is the number of versions kept, so it is approximate.

# COMMAND ----------

dbutils.widgets.text("catalog", "capstone_ws", "Catalog")

CATALOG = dbutils.widgets.get("catalog").strip()

tables = [
    "calendar",
    "regions",
    "stores",
    "customers",
    "products",
    "promotions",
    "transactions",
    "returns",
    "online_orders",
    "inventory_events",
]

bronze_of = {
    "calendar": "bronze_calendar",
    "transactions": "bronze_transactions",
    "returns": "bronze_returns",
    "online_orders": "bronze_online_orders",
    "inventory_events": "bronze_store_inventory_events",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: build the four pieces of the view
# MAGIC Each piece is one `SELECT` per table, joined with `UNION ALL`.
# MAGIC - `rows_checked`: how many rows each table received (Silver plus quarantine).
# MAGIC - `quarantine_reasons`: one row per broken quarantine rule of every quarantined row.
# MAGIC - `warn_reasons`: one row per warn rule listed in `dq_flags` of every Silver row.
# MAGIC - `bronze_rows`: the Bronze row count of the tables where one Bronze row becomes one Silver row. The difference is the number of exact duplicates removed.

# COMMAND ----------

rows_checked = " UNION ALL ".join(
    f"""
    SELECT '{table}' AS table_name,
           (SELECT count(*) FROM {CATALOG}.silver.{table})
         + (SELECT count(*) FROM {CATALOG}.quarantine.{table}) AS records_checked
    """
    for table in tables
)

quarantine_reasons = " UNION ALL ".join(
    f"SELECT dataset AS table_name, explode(reasons) AS reason FROM {CATALOG}.quarantine.{table}"
    for table in tables
)

warn_reasons = " UNION ALL ".join(
    f"SELECT '{table}' AS table_name, explode(split(dq_flags, ',')) AS reason FROM {CATALOG}.silver.{table}"
    for table in tables
)

bronze_rows = " UNION ALL ".join(
    f"SELECT '{table}' AS table_name, (SELECT count(*) FROM {CATALOG}.bronze.{bronze}) AS bronze_rows"
    for table, bronze in bronze_of.items()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: create the view
# MAGIC The rule name looks like `accuracy_quantity_positive`, so the quality dimension is the part before the rule name. The view splits it with a regular expression.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE VIEW {CATALOG}.logging.dq_metrics AS

    WITH rows_checked AS ({rows_checked}),

    failures AS (
        SELECT table_name, reason, 'quarantine' AS action, count(*) AS records_failed
        FROM ({quarantine_reasons})
        GROUP BY table_name, reason

        UNION ALL

        SELECT table_name, reason, 'warn' AS action, count(*) AS records_failed
        FROM ({warn_reasons})
        GROUP BY table_name, reason
    ),

    rule_rows AS (
        SELECT f.table_name,
               regexp_extract(f.reason, '^(completeness|validity|accuracy|consistency|referential_integrity)_(.+)$', 1) AS kpi,
               regexp_extract(f.reason, '^(completeness|validity|accuracy|consistency|referential_integrity)_(.+)$', 2) AS rule,
               f.action,
               c.records_checked,
               f.records_failed
        FROM failures f
        JOIN rows_checked c ON c.table_name = f.table_name
    ),

    duplicate_rows AS (
        SELECT b.table_name,
               'uniqueness' AS kpi,
               'exact_duplicate' AS rule,
               'drop' AS action,
               b.bronze_rows AS records_checked,
               greatest(b.bronze_rows - c.records_checked, 0) AS records_failed
        FROM ({bronze_rows}) b
        JOIN rows_checked c ON c.table_name = b.table_name
    )

    SELECT table_name,
           kpi,
           rule,
           action,
           records_checked,
           records_failed,
           round(try_divide(records_failed, records_checked) * 100, 4) AS failure_pct,
           current_timestamp() AS run_ts
    FROM (
        SELECT * FROM rule_rows
        UNION ALL
        SELECT * FROM duplicate_rows
    )
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: show the rules that failed

# COMMAND ----------

display(
    spark.table(f"{CATALOG}.logging.dq_metrics")
    .where("records_failed > 0")
    .orderBy("table_name", "kpi", "rule")
)
