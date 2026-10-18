# Databricks notebook source
# MAGIC %md
# MAGIC # 00_config: shared Bronze settings
# MAGIC Loaded by every notebook with `%run`. Defines names, reads secrets from the Key Vault backed scope and points Spark at ADLS. Creates nothing.
# MAGIC Job parameters: `catalog`, `secret_scope`, `storage_account`, `landing_container`, `checkpoint_container`, `reference_container`.

# COMMAND ----------

dbutils.widgets.text("catalog", "capstone_db_ws", "Catalog")
dbutils.widgets.text("secret_scope", "keyvault", "Key Vault backed secret scope")
dbutils.widgets.text("storage_account", "", "ADLS storage account name")
dbutils.widgets.text("landing_container", "landing", "Container with the CSV landing folders")
dbutils.widgets.text("checkpoint_container", "checkpoints", "Container for streaming checkpoints")
dbutils.widgets.text("reference_container", "reference", "Container with master_ids.json and the Mongo source files")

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
