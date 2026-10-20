"""Silver data-quality summary: logging.dq_metrics, one row per table and rule (materialized view, because it aggregates).

records_checked = rows in silver + quarantine (after exact-duplicate removal); records_failed = rows that broke the rule
(quarantine rules from quarantine.reasons, warn rules from silver.dq_flags); uniqueness:exact_duplicate compares with Bronze.
"""
import os
import sys
from functools import reduce

try:  # lets the pipeline import rules.py from the parent folder
    _here = os.path.dirname(os.path.abspath(__file__))
    for _p in (_here, os.path.dirname(_here)):
        if _p not in sys.path:
            sys.path.append(_p)
except NameError:
    pass

import dlt
from pyspark.sql import functions as F

from rules import REGISTRY, bronze_name, spark

COLUMNS = ["table_name", "kpi", "rule", "action", "records_checked", "records_failed", "failure_pct", "run_ts"]


def table_metrics(name, spec):
    """Metrics of one Silver table as a DataFrame with COLUMNS."""
    cat = spark().conf.get("source_catalog")
    s, q = spark().read.table(f"{cat}.silver.{name}"), spark().read.table(f"{cat}.quarantine.{name}")
    out = s.groupBy().count().withColumnRenamed("count", "n_silver").crossJoin(q.groupBy().count().withColumnRenamed("count", "n_quar"))
    out = out.crossJoin(spark().read.table(bronze_name(spec["bronze"])).groupBy().count().withColumnRenamed("count", "n_bronze"))
    rules = spark().createDataFrame([(a, k, r, f"{k}:{r}") for a, k, r, _ in spec["rules"]],
                                    "action string, kpi string, rule string, reason string")
    fails = (q.select(F.explode("reasons").alias("reason")).unionByName(s.select(F.explode(F.split("dq_flags", ",")).alias("reason")))
              .groupBy("reason").agg(F.count("*").alias("records_failed")))
    per_rule = (rules.join(fails, "reason", "left").crossJoin(out)
                .select("kpi", "rule", "action", (F.col("n_silver") + F.col("n_quar")).alias("records_checked"),
                        F.coalesce("records_failed", F.lit(0)).alias("records_failed")))
    dups = out.select(F.lit("uniqueness").alias("kpi"), F.lit("exact_duplicate").alias("rule"), F.lit("drop").alias("action"),
                      F.col("n_bronze").alias("records_checked"), (F.col("n_bronze") - F.col("n_silver") - F.col("n_quar")).alias("records_failed"))
    pct = F.when(F.col("records_checked") > 0, F.round(F.col("records_failed") / F.col("records_checked") * 100, 4))
    return (per_rule.unionByName(dups).withColumn("table_name", F.lit(name)).withColumn("failure_pct", pct)
            .withColumn("run_ts", F.current_timestamp()).select(*COLUMNS))


@dlt.table(name="logging.dq_metrics", table_properties={"quality": "silver"},
           comment="Purpose: data-quality summary of Silver. Grain: one row per table and rule. Source: silver.* and quarantine.* tables. "
                   "Owner: Silver team. failure_pct = records_failed / records_checked * 100.")
def dq_metrics():
    return reduce(lambda a, b: a.unionByName(b), [table_metrics(n, spec) for n, spec in REGISTRY.items()])
