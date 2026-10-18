# Databricks notebook source
# MAGIC %md
# MAGIC # 01_mongodb_ingest: MongoDB Atlas to Bronze
# MAGIC Reads the `customers` and `products` collections (database `maven_db`) and appends every document version not yet in Bronze.
# MAGIC Load type: full read of the collection on every run (the collections are small), incremental append: a document version is recognised by a hash of its fields, so only new or changed versions are added, a rerun adds 0 rows and old versions are kept (input for SCD2). Every field is a string.
# MAGIC Credentials come from the Key Vault scope; `mongodb+srv` uses TLS. Metadata: `_ingested_at`, `_source_system`, `_batch_id`.

# COMMAND ----------

# MAGIC %pip install -q pymongo

# COMMAND ----------

# MAGIC %run ../../00_setup/00_config

# COMMAND ----------

from urllib.parse import quote_plus
from pymongo import MongoClient
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

client = MongoClient(
    f"mongodb+srv://{quote_plus(secret('Mongo-user'))}:{quote_plus(secret('Mongo-password'))}"
    f"@{secret('Mongo-host')}/?retryWrites=true&w=majority", serverSelectionTimeoutMS=15000)
client.admin.command("ping")
db = client["maven_db"]


def to_dataframe(docs):
    """Documents as an all-string DataFrame (a field a document lacks is null)."""
    columns = ["_id"] + sorted({k for d in docs for k in d if k != "_id"})
    rows = [tuple(None if d.get(c) is None else str(d[c]) for c in columns) for d in docs]
    return spark.createDataFrame(rows, StructType([StructField(c, StringType()) for c in columns]))


def with_hash(df, columns):
    present = set(df.columns)
    fields = [F.col(c) if c in present else F.lit(None).cast("string").alias(c) for c in columns]
    return df.withColumn("_doc_hash", F.sha2(F.to_json(F.struct(*fields)), 256))


def ingest_collection(collection):
    table, run_id, started = bronze_table(collection), new_run_id(), datetime.now(timezone.utc)
    before = table_count(table)
    try:
        docs = list(db[collection].find({}))
        if docs:
            new = to_dataframe(docs)
            business = sorted(c for c in new.columns if not c.startswith("_"))
            new = with_hash(new, business).dropDuplicates(["_doc_hash"])
            if spark.catalog.tableExists(table):
                seen = with_hash(spark.table(table), business).select("_doc_hash")
                new = new.join(seen, "_doc_hash", "left_anti")
            (new.drop("_doc_hash")
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_source_system", F.lit("MONGODB"))
                .withColumn("_batch_id", F.lit(run_id))
                .write.mode("append").option("mergeSchema", "true").saveAsTable(table))
    except Exception as e:
        log_ingestion("MONGODB", collection, table, run_id, started, before, table_count(table), "FAILED", str(e))
        raise
    after = table_count(table)
    log_ingestion("MONGODB", collection, table, run_id, started, before, after, message=f"documents read={len(docs)}")
    print(f"{table}: {before} -> {after} (+{after - before})")


for collection in ("customers", "products"):
    ingest_collection(collection)
client.close()

# COMMAND ----------

document_table("customers", "Customer documents from MongoDB, every version kept.", "one row per document version", "MONGODB")
document_table("products", "Product documents from MongoDB, every version kept.", "one row per document version", "MONGODB")
