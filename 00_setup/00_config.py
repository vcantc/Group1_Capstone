# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00_config: shared Bronze settings
# MAGIC Loaded by every notebook with `%run`. Defines names, reads secrets from the Key Vault backed scope and points Spark at ADLS. Creates nothing.
# MAGIC Job parameters: `catalog`, `secret_scope`, `storage_account`, `landing_container`.
# MAGIC Reference files (`master_ids.json`, Mongo `.ndjson`) live in the managed Volume `bronze.reference`; checkpoints in `bronze.checkpoints`.

# COMMAND ----------

dbutils.widgets.text("catalog", "capstone_ws", "Catalog")
dbutils.widgets.text("secret_scope", "keyvaultcap", "Key Vault backed secret scope")
dbutils.widgets.text("storage_account", "stcapstone1", "ADLS storage account name")
dbutils.widgets.text("landing_container", "landing", "Container with the CSV landing folders")

CATALOG        = dbutils.widgets.get("catalog").strip()
SECRET_SCOPE   = dbutils.widgets.get("secret_scope").strip()
STORAGE_ACCOUNT = dbutils.widgets.get("storage_account").strip()
if not STORAGE_ACCOUNT:
    raise ValueError("Job parameter storage_account is required")

BRONZE, SILVER, GOLD, QUARANTINE, LOGGING = "bronze", "silver", "gold", "quarantine", "logging"

# Key Vault secret names (the scope exposes them under the same names)
SECRET_NAMES = ["Mongo-host", "Mongo-user", "Mongo-password",
                "confluent-bootstrap", "confluent-api-key", "confluent-api-secret", "access-key"]

INGESTION_LOG_TABLE = f"{CATALOG}.{LOGGING}.bronze_ingestion_log"

# COMMAND ----------

import uuid
from datetime import datetime, timezone


def secret(name):
    """Secret value without invisible characters (a pasted secret can carry a leading null byte)."""
    value = dbutils.secrets.get(SECRET_SCOPE, name)
    return "".join(c for c in value if c.isprintable() and ord(c) < 127).strip()


# Storage access: the account key comes from Key Vault and is only set on this Spark session
try:
    spark.conf.set(f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net", secret("access-key"))
except Exception:
    print(f"⚠ Account-key auth unavailable on this compute. "
          f"Ensure a UC external location covers abfss://*@{STORAGE_ACCOUNT}.dfs.core.windows.net")


def abfss(container, path=""):
    base = f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
    return f"{base}/{path}" if path else base


LANDING    = abfss(dbutils.widgets.get("landing_container").strip())
CHECKPOINT = f"/Volumes/{CATALOG}/{BRONZE}/checkpoints"   # managed Volume, created by 01_create_schemas
REFERENCE  = f"/Volumes/{CATALOG}/{BRONZE}/reference"   # managed Volume with master_ids.json and the Mongo source files


def bronze_table(dataset):
    return f"{CATALOG}.{BRONZE}.bronze_{dataset}"


def table_count(table):
    return spark.table(table).count() if spark.catalog.tableExists(table) else 0


def new_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + uuid.uuid4().hex[:6]


def log_ingestion(source_system, dataset, table, run_id, started, before, after, status="SUCCEEDED", message=""):
    """One row per dataset per run in logging.bronze_ingestion_log (load and batch metadata)."""
    row = [(source_system, dataset, table, run_id, started, datetime.now(timezone.utc), before, after,
            None if before is None or after is None else after - before, status, (message or "")[:1000])]
    (spark.createDataFrame(row, "source_system string, dataset string, target_table string, run_id string, "
                                "started_at timestamp, finished_at timestamp, rows_before bigint, rows_after bigint, "
                                "rows_added bigint, status string, message string")
          .write.mode("append").saveAsTable(INGESTION_LOG_TABLE))


def document_table(dataset, purpose, grain, source, owner="Bronze team"):
    """Table comment and properties: purpose, grain, owner and source."""
    table = bronze_table(dataset)
    comment = f"Bronze: {purpose} Grain: {grain}. Source: {source}. Raw and append-only; cleaning happens in Silver."
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('data_owner' = '{owner}', 'source_system' = '{source}', 'layer' = 'bronze')")


print(f"catalog={CATALOG} | scope={SECRET_SCOPE} | account={STORAGE_ACCOUNT}")