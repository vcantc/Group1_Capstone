# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_create_schemas: project foundation (first task of the job)
# MAGIC Checks the Key Vault secrets and the ADLS containers, then creates the schemas, the Volumes and the ingestion log. Safe to run again.

# COMMAND ----------

# DBTITLE 1,Load shared config
# MAGIC %run ./00_config $storage_account="stcapstone1"

# COMMAND ----------

SCHEMAS = {
    BRONZE:     "Raw data from CSV, MongoDB and Kafka plus ingestion metadata",
    SILVER:     "Cleaned, typed and deduplicated data",
    GOLD:       "Business-ready facts, dimensions and KPIs",
    QUARANTINE: "Rows rejected by Silver quality rules, one table per Silver table. Engineers only",
    LOGGING:    "Ingestion log, Kafka stream health, data quality metrics, test results and answer key",
}

# Fail early and clearly when a secret or a container is missing
available = {s.key.lower() for s in dbutils.secrets.list(SECRET_SCOPE)}
missing = [n for n in SECRET_NAMES if n.lower() not in available]
if missing:
    raise RuntimeError(f"Secrets missing in scope '{SECRET_SCOPE}': {missing}")
for place in (LANDING,):
    dbutils.fs.ls(place)

for schema, comment in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

# Streaming and Auto Loader checkpoints live in a managed Unity Catalog Volume (path = CHECKPOINT in 00_config)
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{BRONZE}.checkpoints COMMENT 'Streaming and Auto Loader checkpoints'")
# Source-simulator files (master_ids.json, Mongo .ndjson) are uploaded here by hand (path = REFERENCE in 00_config)
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{BRONZE}.reference COMMENT 'master_ids.json and the Mongo source files'")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {INGESTION_LOG_TABLE} (
  source_system STRING, dataset STRING, target_table STRING, run_id STRING,
  started_at TIMESTAMP, finished_at TIMESTAMP, rows_before BIGINT, rows_after BIGINT,
  rows_added BIGINT, status STRING, message STRING
) COMMENT 'Bronze ingestion audit log: one row per dataset per run, all sources'
""")
print("Ready:", [f"{CATALOG}.{s}" for s in SCHEMAS], "|", INGESTION_LOG_TABLE)