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


# ------------------------------------------------------------ fake Auto Loader and Kafka sources
class FakeReader:
    def __init__(self):
        self.fmt, self.opts = None, {}

    def format(self, f):
        self.fmt = f
        return self

    def option(self, k, v):
        self.opts[k] = v
        return self

    def options(self, **kw):
        self.opts.update(kw)
        return self

    def load(self, path=None):
        local = path.replace("file://", "")
        if self.fmt == "cloudFiles":
            return self._cloud_files(local)
        raise ValueError(self.fmt)

    def _cloud_files(self, folder):
        """Schema = all header columns of the files so far, all strings. A schema that differs from the stored one stops
        the stream once (Auto Loader addNewColumns behaviour); the next attempt uses the new schema."""
        from pyspark.sql import functions as F
        cols = []
        for f in sorted(glob.glob(f"{folder}/*.csv")):
            for c in open(f, encoding="utf-8").readline().strip().split(","):
                if c not in cols:
                    cols.append(c)
        sdir = self.opts["cloudFiles.schemaLocation"].replace("file://", "")
        os.makedirs(sdir, exist_ok=True)
        marker = f"{sdir}/schema.json"
        stored = json.load(open(marker)) if os.path.exists(marker) else None
        json.dump(cols, open(marker, "w"))
        if stored is not None and stored != cols:
            raise Exception("[UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_RECORD_WITH_FILE_PATH] UnknownFieldException: new columns")
        ddl = ", ".join(f"`{c}` STRING" for c in cols)
        norm = f"{sdir}/../normalized"      # Spark's CSV reader matches columns by position; Auto Loader matches by name
        os.makedirs(norm, exist_ok=True)
        import csv as _csv
        for f in sorted(glob.glob(f"{folder}/*.csv")):
            target = f"{norm}/{os.path.basename(f)}"
            if not os.path.exists(target):
                with open(f, newline="", encoding="utf-8") as src, open(target, "w", newline="", encoding="utf-8") as out:
                    w = _csv.DictWriter(out, fieldnames=cols, restval="")
                    w.writeheader()
                    w.writerows(_csv.DictReader(src))
        return (spark.readStream.format("csv").option("header", "true").schema(ddl).load(norm)
                .withColumn("_rescued_data", F.lit(None).cast("string")))


class SparkProxy:
    def __init__(self, s):
        self._s = s

    def __getattr__(self, n):
        return getattr(self._s, n)

    def sql(self, query, *a, **k):
        if query.startswith("CREATE VOLUME"):   # Unity Catalog Volumes do not exist on the open-source engine
            return None
        return self._s.sql(query, *a, **k)

    @property
    def readStream(self):
        return KafkaOrFiles()


class KafkaOrFiles(FakeReader):
    def format(self, f):
        self.fmt = f
        return self

    def load(self, path=None):
        if self.fmt == "kafka":
            topic = self.opts["subscribe"]
            assert "kafka.sasl.jaas.config" in self.opts and self.opts["kafka.security.protocol"] == "SASL_SSL"
            d = f"{WORK}/kafka_source/{topic}"
            return (spark.readStream.schema("key binary, value binary, topic string, partition int, offset long, timestamp timestamp")
                    .parquet(d))
        return super().load(path)


# ------------------------------------------------------------ fake dbutils and notebook runner
SECRETS = {"Mongo-host": "cluster0.example.mongodb.net", "Mongo-user": "user\x00", "Mongo-password": "p@ss/word",
           "confluent-bootstrap": "pkc-test.confluent.cloud:9092", "confluent-api-key": "KEY", "confluent-api-secret": "SECRET",
           "access-key": "ACCOUNTKEY=="}


def local_path(p):
    p = str(p)
    if p.startswith("file://"):
        return p[7:]
    raise ValueError(f"not a test path: {p}")


class FakeDbutils:
    def __init__(self, params):
        outer = self

        class Widgets:
            values = dict(params)

            def text(self, name, default="", label=""):
                self.values.setdefault(name, default)

            def dropdown(self, name, default, choices, label=""):
                assert default in choices
                self.values.setdefault(name, default)

            def get(self, name):
                return self.values[name]

        class Secrets:
            def get(self, scope, key):
                assert scope == outer.params.get("secret_scope", "keyvault"), scope
                return SECRETS[key]

            def list(self, scope):
                return [types.SimpleNamespace(key=k.lower()) for k in outer.secret_keys]

        class Fs:
            def ls(self, p):
                d = local_path(p)
                return [types.SimpleNamespace(path=f"file://{os.path.join(d, n)}", name=n) for n in os.listdir(d)]

        self.params, self.secret_keys = params, list(SECRETS)
        self.widgets, self.secrets, self.fs = Widgets(), Secrets(), Fs()


def run_notebook(path, params, ns=None, secret_keys=None):
    """Executes a notebook-format .py: %run cells run the other file in the same namespace; %pip and %md are skipped."""
    top = ns is None
    if top:
        db = FakeDbutils({"catalog": "spark_catalog", "storage_account": "acct", **params})
        if secret_keys is not None:
            db.secret_keys = secret_keys
        ns = {"spark": SparkProxy(spark), "dbutils": db, "__name__": "__nb__", "STORE": STORE}
    text = open(path, encoding="utf-8").read().replace("# Databricks notebook source\n", "", 1)
    for cell in text.split("\n# COMMAND ----------\n"):
        lines = [l for l in cell.strip().splitlines()]
        if lines and all(l.startswith("# MAGIC") or not l.strip() for l in lines):
            magic = " ".join(l.replace("# MAGIC", "").strip() for l in lines)
            if magic.startswith("%run"):
                rel = magic.split(None, 1)[1].strip()
                target = os.path.normpath(os.path.join(os.path.dirname(path), rel))
                run_notebook(target if target.endswith(".py") else target + ".py", params, ns)
            continue
        code = cell.replace('f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net"', 'f"file://{STORE}/{container}"')
        code = code.replace('f"/Volumes/{CATALOG}/{BRONZE}/checkpoints"', 'f"file://{STORE}/checkpoints"')
        exec(compile(code, path, "exec"), ns)
    return ns

