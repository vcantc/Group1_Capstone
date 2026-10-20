"""End-to-end test on a REAL declarative pipeline engine (open-source Spark Declarative Pipelines, Spark 4.1).

1. builds the Bronze tables (batch + Kafka) from the synthetic data on a local Spark Connect server
2. copies the delivered Silver files into a Databricks-like layout (02_silver/rules.py, batch/, streaming/)
3. runs `spark-pipelines run` for the batch pipeline, then the streaming pipeline
4. checks the output tables: contract (names, types, writable), quarantine vs the answer key, counts, event_id uniqueness

Needs a Spark Connect server (SPARK_REMOTE) and the venv41 environment. Not part of what you deploy.
"""
import csv
import json
import os
import shutil
import subprocess
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
SILVER = os.path.join(os.path.dirname(HERE), "02_silver")
SYN, GEN, WORK = (os.path.abspath(a) for a in sys.argv[1:4])
REMOTE = os.environ.get("SPARK_REMOTE", "sc://localhost:15002")
sys.path.insert(0, HERE)
sys.path.insert(0, SILVER)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import bronze_build  # noqa: E402
import contract  # noqa: E402

spark = SparkSession.builder.remote(REMOTE).getOrCreate()
problems = []


def expect(c, m):
    if not c:
        problems.append(m)
        print("  FAIL:", m)


# ---------------------------------------------------------------- 1. Bronze
for db in ("bronze", "silver", "quarantine", "logging", "gold"):
    spark.sql(f"DROP DATABASE IF EXISTS spark_catalog.{db} CASCADE")
    spark.sql(f"CREATE DATABASE spark_catalog.{db}")
shutil.rmtree(WORK, ignore_errors=True)
os.makedirs(WORK)

EXPORT = os.environ.get("BRONZE_EXPORT")     # Bronze written by run_bronze.py (the real notebooks); else built directly
STREAM_ROOT = f"{WORK}/bronze_stream"
LABEL = {}
if EXPORT:
    print("loading Bronze exported by run_bronze.py ...")
    os.makedirs(STREAM_ROOT)
    for t in sorted(os.listdir(EXPORT)):
        spark.read.parquet(f"{EXPORT}/{t}").write.mode("overwrite").saveAsTable(f"spark_catalog.bronze.{t}")
        shutil.copytree(f"{EXPORT}/{t}", f"{STREAM_ROOT}/{t}")
        print(f"  {t}: {spark.table('spark_catalog.bronze.' + t).count()} rows")
else:
    print("building Bronze ...")
    batch = bronze_build.build_batch(spark, SYN)
    for ds, df in batch.items():
        df.write.mode("overwrite").saveAsTable(f"spark_catalog.bronze.bronze_{ds}")
        df.write.mode("overwrite").parquet(f"{STREAM_ROOT}/bronze_{ds}")
    kb, REFS, LABEL, master = bronze_build.build_kafka(spark, SYN, GEN)
    for ds, df in kb.items():
        df.write.mode("overwrite").saveAsTable(f"spark_catalog.bronze.bronze_{ds}")
        df.write.mode("overwrite").parquet(f"{STREAM_ROOT}/bronze_{ds}")
    for ds in list(batch) + list(kb):
        print(f"  bronze_{ds}: {spark.table('spark_catalog.bronze.bronze_' + ds).count()} rows")
