# Databricks notebook source
# MAGIC %md
# MAGIC # 01_csv_autoloader_ingest: CSV files on ADLS to Bronze
# MAGIC Auto Loader reads every new file in `landing/<dataset>/` and appends it to `bronze.bronze_<dataset>`. Every column stays a string.
# MAGIC The checkpoint remembers loaded files, so a rerun adds 0 rows. New columns are added to the table, unparseable values go to `_rescued_data`.
# MAGIC Metadata on every row: `_ingested_at`, `_source_file`, `_source_system`, `_batch_id`, plus `_rescued_data` from Auto Loader.

# COMMAND ----------

# MAGIC %run ../../00_setup/00_config

# COMMAND ----------

from pyspark.sql import functions as F

DATASETS = ["transactions", "returns", "calendar", "stores", "regions", "promotions"]
MAX_ATTEMPTS = 5   # a new column stops the stream once on purpose; the next attempt loads it


def ingest_csv(dataset):
    table, run_id, started = bronze_table(dataset), new_run_id(), datetime.now(timezone.utc)
    before = table_count(table)
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            (spark.readStream.format("cloudFiles")
                  .option("cloudFiles.format", "csv")
                  .option("header", "true")
                  .option("cloudFiles.inferColumnTypes", "false")
                  .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                  .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/csv/{dataset}/schema")
                  .load(f"{LANDING}/{dataset}")
                  .withColumn("_ingested_at", F.current_timestamp())
                  .withColumn("_source_file", F.col("_metadata.file_path"))
                  .withColumn("_source_system", F.lit("CSV_ADLS"))
                  .withColumn("_batch_id", F.lit(run_id))
                  .writeStream
                  .option("checkpointLocation", f"{CHECKPOINT}/csv/{dataset}/checkpoint")
                  .option("mergeSchema", "true")
                  .trigger(availableNow=True)
                  .toTable(table)
                  .awaitTermination())
            break
        except Exception as e:
            if ("UnknownFieldException" in str(e) or "UNKNOWN_FIELD" in str(e)) and attempt < MAX_ATTEMPTS:
                continue
            log_ingestion("CSV_ADLS", dataset, table, run_id, started, before, table_count(table), "FAILED", str(e))
            raise
    after = table_count(table)
    log_ingestion("CSV_ADLS", dataset, table, run_id, started, before, after, message=f"attempts={attempt}")
    print(f"{table}: {before} -> {after} (+{after - before})")


for dataset in DATASETS:
    ingest_csv(dataset)

# COMMAND ----------

for dataset in DATASETS:
    document_table(dataset, f"CSV file rows of {dataset} loaded by Auto Loader.", "one row per CSV line", "CSV_ADLS")