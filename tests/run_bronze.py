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


# ------------------------------------------------------------ fake MongoDB Atlas
from mongomock.collection import BulkOperationBuilder  # mongomock is older than pymongo: ignore the newer 'sort' argument
_add_replace = BulkOperationBuilder.add_replace
BulkOperationBuilder.add_replace = lambda self, selector, replacement, upsert=False, collation=None, hint=None, **kw: _add_replace(self, selector, replacement, upsert, collation, hint)
MONGO = mongomock.MongoClient()
pymongo.MongoClient = lambda *a, **k: (setattr(pymongo, "last_mongo_uri", a[0]), MONGO)[1]


def count(table):
    return spark.table(f"spark_catalog.bronze.bronze_{table}").count()


def stage_landing(dataset, files):
    d = f"{STORE}/landing/{dataset}"
    os.makedirs(d, exist_ok=True)
    for f in files:
        shutil.copy(f, d)


def header(f):
    return open(f, encoding="utf-8").readline().strip()


B = f"{SYN}/batch"
csvs = {"transactions": sorted(glob.glob(f"{B}/transactions/*.csv") + glob.glob(f"{B}/special/*.csv")),
        "returns": sorted(glob.glob(f"{B}/returns/*.csv"))}
for ds, name in (("calendar", "Calendar"), ("regions", "Regions"), ("stores", "Stores"), ("promotions", "Promotions")):
    csvs[ds] = [f"{B}/reference/MavenMarket_{name}.csv", f"{B}/reference_changes/MavenMarket_{name}_changes.csv"]
for f in glob.glob(f"{SYN}/mongo/*.ndjson") + [f"{SYN}/kafka/master_ids.json"]:
    shutil.copy(f, f"{STORE}/reference")
P = {"landing_container": "landing", "reference_container": "reference"}

# ---------------------------------------------------------------- 1. setup
print("== 01_create_schemas")
try:
    run_notebook(f"{SETUP_DIR}/01_create_schemas.py", P, secret_keys=["mongo-host"])
    expect(False, "setup should fail when secrets are missing")
except RuntimeError as e:
    expect("Secrets missing" in str(e) and "access-key" in str(e), f"unexpected setup error {e}")
    print("  missing secrets detected:", str(e)[:90])
run_notebook(f"{SETUP_DIR}/01_create_schemas.py", P)
schemas = {r[0] for r in spark.sql("SHOW SCHEMAS IN spark_catalog").collect()}
expect({"bronze", "silver", "gold", "quarantine", "logging"} <= schemas, f"schemas missing: {schemas}")

# ---------------------------------------------------------------- 2. CSV (round 1: base-header files; round 2: new columns; round 3: rerun)
print("== csv auto loader")
from collections import Counter
base_header = {ds: Counter(header(f) for f in fs).most_common(1)[0][0] for ds, fs in csvs.items()}
for ds, fs in csvs.items():
    stage_landing(ds, [f for f in fs if header(f) == base_header[ds]])
CSV_NB = f"{BRONZE_DIR}/csv_adls/01_csv_autoloader_ingest.py"
run_notebook(CSV_NB, P)
round1 = {ds: count(ds) for ds in csvs}
print("  round 1:", round1)
for ds, fs in csvs.items():
    stage_landing(ds, [f for f in fs if header(f) != base_header[ds]])
run_notebook(CSV_NB, P)
round2 = {ds: count(ds) for ds in csvs}
print("  round 2:", round2)
run_notebook(CSV_NB, P)
round3 = {ds: count(ds) for ds in csvs}
expect(round3 == round2, f"CSV rerun added rows: {round2} -> {round3}")
expect(round2["transactions"] > round1["transactions"], "new-column files were not loaded")
cols = spark.table("spark_catalog.bronze.bronze_transactions").columns
expect({"qty", "channel", "_rescued_data", "_ingested_at", "_source_file", "_source_system", "_batch_id"} <= set(cols), f"transactions columns {cols}")
expect(spark.table("spark_catalog.bronze.bronze_transactions").where("_source_file NOT LIKE '%.csv'").count() == 0, "bad _source_file")

# ---------------------------------------------------------------- 3. Mongo (every stage, ingest after each)
print("== mongodb")
LOADER, INGEST = f"{BRONZE_DIR}/mongodb/00_mongo_source_loader.py", f"{BRONZE_DIR}/mongodb/01_mongodb_ingest.py"
for stage in ("initial", "changes_1", "changes_2", "defects"):
    run_notebook(LOADER, {**P, "stage": stage, "reset": "yes" if stage == "initial" else "no"})
    run_notebook(INGEST, P)
expect("mongodb+srv://user:p%40ss%2Fword@" in pymongo.last_mongo_uri, f"uri {pymongo.last_mongo_uri}")   # null byte stripped, password quoted
before = (count("customers"), count("products"))
run_notebook(INGEST, P)
expect((count("customers"), count("products")) == before, "Mongo rerun added rows")
print("  customers, products:", before)
try:
    run_notebook(LOADER, {**P, "stage": "initial", "reset": "no"})
    expect(False, "initial without reset on a filled collection should refuse")
except RuntimeError:
    pass

# ---------------------------------------------------------------- 4. Kafka (two runs on growing data, then a rerun)
print("== kafka")
msgs, _ = bronze_build.kafka_messages(SYN, GEN, 6000)
KAFKA_NB = f"{BRONZE_DIR}/kafka/02_kafka_bronze_ingest.py"
offsets = {}


def publish(batch):
    from pyspark.sql import Row
    rows = {}
    for t, v, d, at in batch:
        off = offsets.get(t, 0)
        offsets[t] = off + 1
        rows.setdefault(t, []).append((None, v.encode(), t, 0, off, at))
    for t, r in rows.items():
        spark.createDataFrame(r, "key binary, value binary, topic string, partition int, offset long, timestamp timestamp") \
            .coalesce(1).write.mode("append").parquet(f"{WORK}/kafka_source/{t}")


half = len(msgs) // 2
os.makedirs(f"{WORK}/kafka_source/online_orders")
os.makedirs(f"{WORK}/kafka_source/store_inventory_events")
publish(msgs[:half])
run_notebook(KAFKA_NB, P)
k1 = (count("online_orders"), count("store_inventory_events"))
publish(msgs[half:])
run_notebook(KAFKA_NB, P)
k2 = (count("online_orders"), count("store_inventory_events"))
run_notebook(KAFKA_NB, P)
k3 = (count("online_orders"), count("store_inventory_events"))
sent = (sum(1 for m in msgs if m[0] == "online_orders"), sum(1 for m in msgs if m[0] == "store_inventory_events"))
print("  after run 1, 2, 3 and sent:", k1, k2, k3, sent)
expect(k2 == sent and k3 == k2 and 0 < k1[0] < k2[0], f"kafka counts {k1} {k2} {k3} vs sent {sent}")
bronze_orders = spark.table("spark_catalog.bronze.bronze_online_orders")
expect(set(bronze_orders.columns) == {"_raw_payload", "_kafka_key", "_kafka_topic", "_kafka_partition", "_kafka_offset",
                                      "_kafka_timestamp", "_ingested_at", "_source_system", "_batch_id"}, f"kafka bronze columns {bronze_orders.columns}")
expect(bronze_orders.where("try_parse_json(_raw_payload) IS NULL").count() > 0, "malformed message was not kept")

# ---------------------------------------------------------------- 5. documentation and logs
print("== comments, properties, logs")
for t in ("transactions", "returns", "calendar", "stores", "regions", "promotions", "customers", "products", "online_orders", "store_inventory_events"):
    full = f"spark_catalog.bronze.bronze_{t}"
    comment = spark.sql(f"DESCRIBE TABLE EXTENDED {full}").where("col_name = 'Comment'").collect()
    props = spark.sql(f"SHOW TBLPROPERTIES {full}").collect()
    expect(comment and comment[0][1].startswith("Bronze:"), f"{t}: table comment missing")
    expect(any(r[0] == "data_owner" for r in props), f"{t}: data_owner property missing")
log = spark.table("spark_catalog.logging.bronze_ingestion_log")
print("  ingestion log rows:", log.count(), "| failed:", log.where("status <> 'SUCCEEDED'").count())
expect(log.where("status <> 'SUCCEEDED'").count() == 0, "failed runs in the ingestion log")
runs = spark.table("spark_catalog.logging.kafka_health")
expect(runs.count() >= 6, f"kafka_health rows {runs.count()}")

# ---------------------------------------------------------------- 6. export Bronze for the Silver test
EXPORT = f"{WORK}/bronze_export"
for r in spark.sql("SHOW TABLES IN spark_catalog.bronze").collect():
    spark.table(f"spark_catalog.bronze.{r.tableName}").write.mode("overwrite").parquet(f"{EXPORT}/{r.tableName}")
print("exported", sorted(os.listdir(EXPORT)))
print("\nDONE:", "all checks passed" if not problems else f"{len(problems)} problem(s)")
sys.exit(1 if problems else 0)
