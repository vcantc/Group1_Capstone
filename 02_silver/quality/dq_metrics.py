# Databricks notebook source
# MAGIC %md
# MAGIC # dq_metrics_view: one view over the two Silver metrics tables
# MAGIC Run as a Job task after `silver_batch` and `silver_streaming`. Creates `logging.dq_metrics` (one row per table and rule), which the
# MAGIC governance dashboard and the pass-rate SLO read. Job parameter: `catalog`.

# COMMAND ----------

dbutils.widgets.text("catalog", "capstone_db_ws", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE VIEW {CATALOG}.logging.dq_metrics AS
    SELECT * FROM {CATALOG}.logging.dq_metrics_batch
    UNION ALL
    SELECT * FROM {CATALOG}.logging.dq_metrics_streaming""")
display(spark.table(f"{CATALOG}.logging.dq_metrics").where("records_failed > 0").orderBy("table_name", "kpi", "rule"))
