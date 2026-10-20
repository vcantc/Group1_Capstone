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
