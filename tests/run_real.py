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

# ---------------------------------------------------------------- 2. deployment layout (the files you deliver)
SILVER_TABLES = ("transactions", "returns", "calendar", "stores", "regions", "promotions", "customers", "products",
                 "online_orders", "inventory_events")
DEPLOY = f"{WORK}/02_silver"
shutil.copytree(SILVER, DEPLOY, ignore=shutil.ignore_patterns("__pycache__"))


def pipeline(name, root, database, files, stream_tables, **more_env):
    """Runs one pipeline with spark-pipelines. `files` are listed one by one: the open-source engine runs a query when
    it is defined, so a file that reads another file's tables must come after it (Databricks resolves this itself)."""
    libs = "".join(f"  - glob:\n      include: {root}/{f}\n" for f in files)
    p = f"{WORK}/{name}.yml"
    open(p, "w").write(f"name: {name}\ncatalog: spark_catalog\ndatabase: {database}\nstorage: file://{WORK}/storage_{name}\n"
                       f"configuration:\n  source_catalog: spark_catalog\nlibraries:\n{libs}")
    env = dict(os.environ, SPARK_REMOTE=REMOTE, PYTHONPATH=f"{HERE}/real:{WORK}/{root}", SILVER_TEST_STREAM_ROOT=STREAM_ROOT,
               STREAM_TABLES=",".join(stream_tables), ALLOW_ANALYSIS_IN_QUERY="1", **more_env)
    r = subprocess.run([sys.executable, "-m", "pyspark.pipelines.cli", "run", "--spec", p], env=env, capture_output=True, text=True, cwd=WORK)
    out = r.stdout + r.stderr
    open(f"{WORK}/{name}.log", "w").write(out)
    tail = [l for l in out.splitlines() if not l.startswith(("WARNING", "Using Spark", "26/", "To adjust")) and "JAVA_TOOL" not in l]
    print(f"\n== pipeline {name}: exit code {r.returncode}")
    print("\n".join(tail[-12:]))
    expect(r.returncode == 0, f"pipeline {name} failed (log: {WORK}/{name}.log)")
    return r.returncode == 0


ok = pipeline("silver", "02_silver", "silver", ["batch/silver_mongo.py", "batch/silver_batch.py", "streaming/silver_kafka.py",
                                                  "quality/dq_metrics.py"], SILVER_TABLES, INLINE_READS="1")   # Mongo first: later files read its tables

# ---------------------------------------------------------------- 3. checks
def table(n):
    return spark.table(f"spark_catalog.{n}")


outputs = {}
if ok:
    for n in SILVER_TABLES:
        outputs[n] = table(f"silver.{n}")
        outputs[f"quarantine.{n}"] = table(f"quarantine.{n}")
print("\ntables found:", len(outputs))
contract.check(outputs, expect, spark)

if ok:
    EXPECTED = {}   # filled after the first verified run
    print("\ncounts (clean, quarantine)")
    for n in SILVER_TABLES:
        got = (outputs[n].count(), outputs[f"quarantine.{n}"].count())
        print(f"  {n:18s} {got}" + (f"  expected {EXPECTED[n]}" if n in EXPECTED else ""))
        expect(n not in EXPECTED or got == EXPECTED[n], f"{n}: counts {got} differ from {EXPECTED.get(n)}")
    key = [] if EXPORT else list(csv.DictReader(open(os.path.join(SYN, "answer_key", "injected_defects.csv"))))
    planted = {}
    for r in key:
        if r["expected_action"] in ("Quarantine", "Rescued data then quarantine", "Fail the pipeline"):
            planted.setdefault(r["dataset"], set()).add(f"{r['file']}#{r['row_in_file']}")
    tbl = {"customers": "customers"}
    for ds in (() if EXPORT else ("calendar", "regions", "stores", "promotions", "customers", "products")):
        got = {r[0] for r in outputs[f"quarantine.{tbl.get(ds, ds)}"].select("source_file").collect()}
        got = {g.split("/", 1)[-1] if g.startswith("TEST/") else g for g in got}
        expect(got == planted.get(ds, set()), f"{ds}: quarantined rows differ from the answer key ({len(got)} vs {len(planted.get(ds, set()))})")
    for ds in ("online_orders", "inventory_events"):
        d = outputs[ds].groupBy("event_id").count().filter("count > 1").count()
        expect(d == 0, f"{ds}: {d} repeated event_ids")
    # dq_metrics: one row per table and rule; duplicates removed match the planted repeat rows
    dq = table("logging.dq_metrics")
    print("\ndq_metrics rows:", dq.count())
    dq.groupBy("table_name").count().orderBy("table_name").show(20, False)
    dq.filter("failure_pct > 0 OR records_failed > 0").orderBy("table_name", "kpi", "rule").show(200, False)
    expect(dq.filter("records_checked < 0 OR records_failed < 0").count() == 0, "dq_metrics has negative counts")
    if key:
        rep = {"transactions": "txn_repeat_row", "returns": "ret_repeat_row"}
        for t, code in rep.items():
            want = sum(1 for r in key if r["defect_code"] == code)
            got = dq.filter(f"table_name = '{t}' AND rule = 'exact_duplicate'").first()["records_failed"]
            print(f"  {t}: exact duplicates removed {got}, planted {want}")
            expect(want <= got <= want + 14, f"{t}: removed {got} duplicates, planted {want} (a few genuine repeats are expected)")

# ---------------------------------------------------------------- 4. Gold
GOLD_SRC = os.environ.get("GOLD_DIR")
if GOLD_SRC and ok:
    shutil.copytree(GOLD_SRC, f"{WORK}/03_gold", ignore=shutil.ignore_patterns("__pycache__", "dashboards", "*.sql"))
    for n in SILVER_TABLES:       # Gold dimensions read Silver as a stream; the test engine reads these parquet copies by path
        outputs[n].write.mode("overwrite").parquet(f"{STREAM_ROOT}/{n}")
    spark.sql("DROP DATABASE IF EXISTS spark_catalog.gold CASCADE")
    spark.sql("CREATE DATABASE spark_catalog.gold")
    # the open-source engine analyses a query when it is defined, so the batch pipeline runs in three steps
    steps = [("gold_dims", "batch/gold_dimensions.py"), ("gold_facts", "batch/gold_facts.py"),
             ("gold_aggs", "batch/gold_aggregates.py"), ("gold_realtime", "realtime/gold_realtime.py")]
    ok_gold = all([pipeline(n, "03_gold", "gold", [f], [], INLINE_READS="1", STREAM_AS_BATCH="1") for n, f in steps])
    print("\nGold tables:")
    for t in spark.sql("show tables in spark_catalog.gold").collect():
        if not t.isTemporary:
            print(f"  {t.tableName:28s} {spark.table('spark_catalog.gold.' + t.tableName).count()}")
    if ok_gold:
        exec(open(os.path.join(HERE, "gold_checks.py")).read())


print("\nDONE:", "all checks passed" if not problems else f"{len(problems)} problem(s)")
sys.exit(1 if problems else 0)
