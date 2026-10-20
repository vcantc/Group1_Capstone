# Databricks notebook source
# MAGIC %md
# MAGIC # 01_gold_governance: row filter, masks, tags, secure views and grants on Gold
# MAGIC Runs after the Gold pipelines (they own the tables, so policies are applied through secure views `gold.v_*`, the
# MAGIC fallback the spec allows when masks and filters cannot be set on pipeline-managed tables). Safe to run again.
# MAGIC
# MAGIC - `gold.region_access(principal, sales_region)`: who sees which region; `ALL` = every region.
# MAGIC - `gold.region_filter(region)`, `gold.mask_pii(value)`, `gold.mask_financial(value)`.
# MAGIC - `gold.v_*`: business names for the dashboards, with the filter and the masks applied.
# MAGIC
# MAGIC Parameters: `catalog`; optional `regional_manager` (a user or group) and `regional_manager_region` for the persona demo.

# COMMAND ----------

dbutils.widgets.text("catalog", "capstone_db_ws", "Catalog")
dbutils.widgets.text("regional_manager", "", "Regional manager user or group (optional)")
dbutils.widgets.text("regional_manager_region", "North West", "Their sales_region")

CATALOG = dbutils.widgets.get("catalog").strip()
G = f"{CATALOG}.gold"

GROUPS = {"engineers": "data_engineers", "analysts": "analysts", "managers": "regional_managers",
          "executives": "executives", "admins": "admins"}
problems = []   # anything the workspace refused, reported at the end


def run(sql, what):
    try:
        spark.sql(sql)
    except Exception as e:
        problems.append(f"{what}: {str(e).splitlines()[0][:200]}")

# COMMAND ----------

# MAGIC %md ## Region mapping and policy functions

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {G}.region_access (principal STRING NOT NULL, sales_region STRING NOT NULL)
COMMENT 'Row-level security mapping: a user or group and the sales_region it may see (ALL = every region). Owner: governance.'
""")

seed = [(GROUPS[g], "ALL") for g in ("engineers", "executives", "admins", "analysts")]
manager = dbutils.widgets.get("regional_manager").strip()
if manager:
    seed.append((manager, dbutils.widgets.get("regional_manager_region").strip()))
spark.createDataFrame(seed, "principal string, sales_region string").createOrReplaceTempView("_region_seed")
spark.sql(f"""
MERGE INTO {G}.region_access t USING _region_seed s
ON t.principal = s.principal AND t.sales_region = s.sales_region
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {G}.region_filter(region STRING) RETURNS BOOLEAN
COMMENT 'TRUE when the current user, or a group they belong to, may see this sales_region (see gold.region_access).'
RETURN EXISTS (SELECT 1 FROM {G}.region_access a
               WHERE (a.sales_region = 'ALL' OR a.sales_region = region)
                 AND (a.principal = current_user() OR is_account_group_member(a.principal)))
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {G}.mask_pii(value STRING) RETURNS STRING
COMMENT 'Personal data in clear only for data engineers and admins; everyone else sees a mask.'
RETURN CASE WHEN is_account_group_member('{GROUPS["engineers"]}') OR is_account_group_member('{GROUPS["admins"]}') THEN value
            WHEN value IS NULL THEN NULL
            ELSE '***MASKED***' END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {G}.mask_financial(value DECIMAL(18,4)) RETURNS DECIMAL(18,4)
COMMENT 'Cost, profit and margin are NULL for analysts.'
RETURN CASE WHEN is_account_group_member('{GROUPS["analysts"]}')
                 AND NOT (is_account_group_member('{GROUPS["engineers"]}') OR is_account_group_member('{GROUPS["admins"]}'))
            THEN NULL ELSE value END
""")

