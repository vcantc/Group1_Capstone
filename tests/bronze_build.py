"""Bronze builders for the real-engine test. build_batch(spark, SYN) and build_kafka(spark, SYN, NB)."""
import csv, glob, json, os, random
from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

def build_batch(spark, SYN):
    BASE = datetime(2026, 10, 1, 0, 0, 0)
    BRONZE = {}      # dataset -> DataFrame


    def frame(rows, cols, ts):
        """rows: list of dicts; every column a string; lineage added."""
        allc = list(cols) + ["_rescued_data"]   # Auto Loader always adds this column
        schema = StructType([StructField(c, StringType()) for c in allc + ["_source_file", "_source_system", "_batch_id"]]
                            + [StructField("_ingested_at", TimestampType())])
        data = [tuple(r.get(c) for c in allc) + (r["_src"], "TEST", r["_src"], ts + timedelta(seconds=r["_order"])) for r in rows]
        return spark.createDataFrame(data, schema)


    def read_csv_dir(paths, start_order):
        """Reads files in order; each file gets its own ingestion time; row numbers are 1-based data rows."""
        out, cols = [], []
        order = start_order
        for p in paths:
            with open(p, newline="", encoding="utf-8") as f:
                rd = csv.DictReader(f)
                for c in rd.fieldnames:
                    if c not in cols:
                        cols.append(c)
                name = os.path.basename(p)
                for i, row in enumerate(rd, start=1):
                    row = {k: (v if v != "" else "") for k, v in row.items()}
                    row["_src"] = f"{name}#{i}"
                    row["_order"] = order
                    out.append(row)
            order += 1
        return out, cols, order


    def union(frames):
        df = frames[0]
        for f in frames[1:]:
            df = df.unionByName(f, allowMissingColumns=True)
        return df


    def csv_bronze(dataset, folders):
        frames, order = [], 0
        for folder in folders:
            paths = sorted(glob.glob(os.path.join(SYN, "batch", folder, "*.csv")))
            for p in paths:
                rows, cols, order = read_csv_dir([p], order)
                frames.append(frame(rows, cols, BASE))
        BRONZE[dataset] = union(frames)


    csv_bronze("transactions", ["transactions", "special"])
    csv_bronze("returns", ["returns"])
    csv_bronze("calendar", ["reference", "reference_changes"][:0] or ["reference"]) if False else None
    for ds, name in (("calendar", "Calendar"), ("regions", "Regions"), ("stores", "Stores"), ("promotions", "Promotions")):
        frames, order = [], 0
        for folder, suffix in (("reference", ""), ("reference_changes", "_changes")):
            p = os.path.join(SYN, "batch", folder, f"MavenMarket_{name}{suffix}.csv")
            rows, cols, order = read_csv_dir([p], order)
            frames.append(frame(rows, cols, BASE))
        BRONZE[ds] = union(frames)


    def mongo_bronze(dataset, prefix):
        frames, order = [], 0
        for stage in ("initial", "changes_1", "changes_2", "defects"):
            p = os.path.join(SYN, "mongo", f"{prefix}_{stage}.ndjson")
            if not os.path.exists(p):
                continue
            rows, cols = [], []
            with open(p, encoding="utf-8") as f:
                for i, line in enumerate(f, start=1):
                    d = json.loads(line)
                    for k in d:
                        if k not in cols:
                            cols.append(k)
                    r = {k: (None if v is None else str(v)) for k, v in d.items()}
                    r["_src"], r["_order"] = f"{os.path.basename(p)}#{i}", order
                    rows.append(r)
            frames.append(frame(rows, cols, BASE))
            order += 1
        BRONZE[dataset] = union(frames)


    mongo_bronze("customers", "customers")
    mongo_bronze("products", "products")


    return BRONZE


def kafka_messages(SYN, GENERATOR, n=30000):
    """Runs the definitions of the delivered Kafka generator notebook (cell 3) with fakes, then builds Bronze rows."""
    import sys, types
    from datetime import datetime as _dt, timezone as _tz
    sys.modules.setdefault("confluent_kafka", types.SimpleNamespace(Producer=object))

    class _Row:
        def __init__(self, v): self.value = v
    class _Reader:
        def option(self, *a): return self
        def text(self, path): return self
        def first(self): return _Row(open(os.path.join(SYN, "kafka", "master_ids.json")).read())
    class _Spark: read = _Reader()
    class _Widgets:
        def text(self, *a): pass
        def get(self, name): return "1"
    class _Dbutils: widgets = _Widgets()
    master = json.load(open(os.path.join(SYN, "kafka", "master_ids.json")))
    ns = {"spark": _Spark(), "dbutils": _Dbutils(), "datetime": _dt, "timezone": _tz, "CATALOG": "c", "LOGGING": "logging",
          "REFERENCE": "ref"}
    cells = open(GENERATOR).read().split("# COMMAND ----------")
    exec(next(c for c in cells if "def order_messages" in c), ns)
    ns["make_order_messages"], ns["make_inventory_messages"] = ns["order_messages"], ns["inventory_messages"]

    rng_start = datetime.now(timezone.utc) - timedelta(hours=12)
    msgs = []   # (topic, value, defect, sent_at)
    for i in range(n):
        now = rng_start + timedelta(seconds=i)
        for m in ns["make_order_messages"](now):
            msgs.append((m["topic"], m["value"], m["defect"], now))
        if i % 2 == 0:
            for m in ns["make_inventory_messages"](now):
                msgs.append((m["topic"], m["value"], m["defect"], now))
    return msgs, master


def build_kafka(spark, SYN, GENERATOR):
    msgs, master = kafka_messages(SYN, GENERATOR)
    BRONZE, LABEL = {}, {}
    for topic, ds in (("online_orders", "online_orders"), ("store_inventory_events", "store_inventory_events")):
        rows, off = [], 0
        for t, v, d, at in msgs:
            if t != topic:
                continue
            rows.append((v, 0, off, at + timedelta(seconds=1), at + timedelta(seconds=2)))
            LABEL[(ds, off)] = d
            off += 1
        raw = spark.createDataFrame(rows, "_raw_payload string, _kafka_partition int, _kafka_offset long, "
                                          "_kafka_timestamp timestamp, _ingested_at timestamp")
        df = (raw.withColumn("_kafka_topic", F.lit(topic)).withColumn("_source_system", F.lit("KAFKA")).withColumn("_batch_id", F.lit("t")))
        BRONZE[ds] = df.persist()

    REFS = {"customers": spark.createDataFrame([(int(c),) for c in master["customer_ids"]], "customer_id int"),
            "stores": spark.createDataFrame([(int(c),) for c in master["stores"]], "store_id int"),
            "products": spark.createDataFrame([(int(c),) for c in master["products"]], "product_id int")}


    return BRONZE, REFS, LABEL, master
