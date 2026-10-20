"""Runs the delivered Bronze notebooks (.py, notebook format) on a local Spark against fakes.

Fakes: dbutils (widgets, secrets, fs), ADLS (local folders), MongoDB Atlas (mongomock), Kafka and Auto Loader (file streams).
Delta is not available offline, so tables are parquet and a column added to a stream or batch write is added to the table
first, which is what Delta mergeSchema does. Writes Bronze to WORK/bronze_export for run_real.py (Silver).
Usage: python run_bronze.py SYN GENERATOR WORK
"""
import glob
import json
import os
import shutil
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
BRONZE_DIR = os.path.join(os.path.dirname(HERE), "01_bronze")
SETUP_DIR = os.path.join(os.path.dirname(HERE), "00_setup")
SYN, GEN, WORK = (os.path.abspath(a) for a in sys.argv[1:4])
sys.path.insert(0, HERE)
import bronze_build  # noqa: E402

import mongomock  # noqa: E402
import pymongo  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql.readwriter import DataFrameWriter  # noqa: E402
from pyspark.sql.streaming.readwriter import DataStreamWriter  # noqa: E402

problems = []


def expect(cond, msg):
    if not cond:
        problems.append(msg)
        print("  FAIL:", msg)


shutil.rmtree(WORK, ignore_errors=True)
STORE = f"{WORK}/storage"
for c in ("landing", "checkpoints", "reference"):
    os.makedirs(f"{STORE}/{c}")

spark = (SparkSession.builder.master("local[2]").config("spark.sql.warehouse.dir", f"{WORK}/wh")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "4").config("spark.driver.memory", "3g")
         .config("javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={WORK}/metastore;create=true").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


# ------------------------------------------------------------ Delta-like schema merge on write (parquet stand-in)
def _merge_columns(df, table):
    if spark.catalog.tableExists(table):
        have = {c.lower() for c in spark.table(table).columns}
        add = [f for f in df.schema.fields if f.name.lower() not in have]
        if add:
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(f'`{f.name}` {f.dataType.simpleString()}' for f in add)})")


_format = DataStreamWriter.format
DataStreamWriter.format = lambda self, f: _format(self, "parquet" if f == "delta" else f)   # no Delta offline
_to_table, _save_as_table = DataStreamWriter.toTable, DataFrameWriter.saveAsTable
DataStreamWriter.toTable = lambda self, t, *a, **k: (_merge_columns(self._df, t), _to_table(self, t, *a, **k))[1]
DataFrameWriter.saveAsTable = lambda self, t, *a, **k: (_merge_columns(self._df, t), _save_as_table(self, t, *a, **k))[1]

