# Databricks notebook source
# MAGIC %md
# MAGIC # 00_mongo_source_loader: source simulator (not ingestion, never scheduled)
# MAGIC Writes the synthetic customers and products files from the `reference` Volume into MongoDB Atlas (database `maven_db`).
# MAGIC Run the stages in order `initial`, `changes_1`, `changes_2`, `defects` and run `01_mongodb_ingest` after each one, so Bronze keeps every version.
# MAGIC Files are named `<collection>_<stage>.ndjson`. `initial` empties the collections first when `reset` is `yes`.

# COMMAND ----------

# MAGIC %pip install -q pymongo

# COMMAND ----------

# MAGIC %run ../../00_setup/00_config

# COMMAND ----------

import json
from datetime import datetime
from urllib.parse import quote_plus
from pymongo import MongoClient, ReplaceOne

dbutils.widgets.dropdown("stage", "initial", ["initial", "changes_1", "changes_2", "defects"], "Stage to load")
dbutils.widgets.dropdown("reset", "no", ["no", "yes"], "Empty the collections first (initial only)")
STAGE, RESET = dbutils.widgets.get("stage"), dbutils.widgets.get("reset") == "yes"
KEYS = {"customers": "customer_id", "products": "product_id"}

client = MongoClient(
    f"mongodb+srv://{quote_plus(secret('Mongo-user'))}:{quote_plus(secret('Mongo-password'))}"
    f"@{secret('Mongo-host')}/?retryWrites=true&w=majority", serverSelectionTimeoutMS=15000)
client.admin.command("ping")
db = client["maven_db"]


def read_documents(path):
    docs = []
    for row in spark.read.text(path).collect():
        if row.value.strip():
            doc = json.loads(row.value)
            if isinstance(doc.get("last_modified"), str):
                try:   # store a real Mongo date; a malformed value stays as text (planted defect)
                    doc["last_modified"] = datetime.fromisoformat(doc["last_modified"].replace("Z", "+00:00")).replace(tzinfo=None)
                except ValueError:
                    pass
            docs.append(doc)
    return docs


for collection, key in KEYS.items():
    path = f"{REFERENCE}/{collection}_{STAGE}.ndjson"
    if not any(f.name == f"{collection}_{STAGE}.ndjson" for f in dbutils.fs.ls(REFERENCE)):
        print(f"{collection}: no file for stage {STAGE}, skipped")
        continue
    docs, before = read_documents(path), db[collection].count_documents({})
    if STAGE == "initial":
        if before and not RESET:
            raise RuntimeError(f"{collection} already has {before} documents; set reset = yes to reload")
        if RESET:
            db[collection].delete_many({})
        db[collection].insert_many(docs)
    elif STAGE.startswith("changes"):
        db[collection].bulk_write([ReplaceOne({key: d[key]}, d, upsert=True) for d in docs])   # same key replaces, new key inserts
    elif db[collection].count_documents({"last_modified": docs[0].get("last_modified")}) == 0:
        db[collection].insert_many(docs)   # defects: extra documents, loaded once
    print(f"{collection}: stage {STAGE} | file documents {len(docs)} | collection {before} -> {db[collection].count_documents({})}")
client.close()
