# Databricks notebook source
# MAGIC %md
# MAGIC # Silver batch: CSV files and MongoDB
# MAGIC Tables: calendar, regions, stores, customers, products, promotions, transactions, returns.
# MAGIC
# MAGIC Pipeline `silver_batch`. This notebook is its only source file. Pipeline setting: `source_catalog` (the catalog that holds the Bronze tables).
# MAGIC
# MAGIC Every table below is built in the same four steps:
# MAGIC
# MAGIC | Step | Object | What it does |
# MAGIC |---|---|---|
# MAGIC | 1 | `<table>_typed` (view) | Reads Bronze, gives every column its real type, checks the foreign keys and lists the rules each row breaks |
# MAGIC | 2 | `<table>_checked` (temporary table) | Built-in expectations: **drop** rows that break a quarantine rule, **count** rows that break a warn rule |
# MAGIC | 3 | `<table>` (Silver table) | The rows that passed. Dimensions are SCD Type 2 (AUTO CDC) |
# MAGIC | 4 | `quarantine.<table>` | The rows that were dropped, with the broken rules and the raw record |
# MAGIC
# MAGIC **Quarantine rule:** the row leaves Silver and is kept in `quarantine.<table>`.
# MAGIC **Warn rule:** the row stays in Silver and the rule name is written to `dq_flags`.
# MAGIC **Fail rule:** the update stops.
# MAGIC
# MAGIC A rule counts as broken only when its condition is false. A missing value is not judged by the other rules, because the completeness rules already catch it.
# MAGIC
# MAGIC Rule names start with the quality dimension: completeness, validity, accuracy, consistency or referential_integrity.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC `BRONZE` is the schema that holds the Bronze tables. The pipeline setting `source_catalog` tells us which catalog it is in.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

BRONZE = spark.conf.get("source_catalog") + ".bronze"

# COMMAND ----------

# MAGIC %md
# MAGIC ## calendar
# MAGIC One row per calendar day. Source: `bronze_calendar`.
# MAGIC
# MAGIC **Quarantine rule:** the date must be present, because a row without a date cannot be used in any report.
# MAGIC
# MAGIC **Warn rules:** none.

# COMMAND ----------

calendar_quarantine = {
    "completeness_date": "date IS NOT NULL",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### calendar: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_calendar` as a stream, remove exact duplicate rows and turn every text column into its real type (a value that cannot be converted becomes NULL). Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="calendar_typed")
def calendar_typed():
    """Calendar days from Bronze with a real date type and the broken rules of each row."""
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_calendar")
        .dropDuplicates(
            ["date"]
        )
        .selectExpr(
            "CAST(try_to_timestamp(trim(date), 'M/d/yyyy') AS DATE) AS date",
            "to_json(struct(*)) AS raw_record",
            "_source_file AS source_file",
            "_ingested_at AS ingestion_ts",
        )
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in calendar_quarantine.items()
    ]
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.lit(None).cast("string"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### calendar: steps 2 to 4
# MAGIC **Step 2, `calendar_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `calendar`:** the Silver table. The rows that passed, without the helper columns.
# MAGIC
# MAGIC **Step 4, `quarantine.calendar`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="calendar_checked", temporary=True)
@dlt.expect_all_or_drop(calendar_quarantine)
def calendar_checked():
    """Rows that passed the calendar quarantine rules; warn rules are only counted."""
    return dlt.read_stream("calendar_typed")


@dlt.table(
    name="calendar",
    comment=(
        "Purpose: one row per calendar day. "
        "Grain: one row per date. "
        "Source: bronze calendar CSV. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py."
    ),
    table_properties={"quality": "silver"},
)
def silver_calendar():
    """The calendar rows that passed, without the helper columns."""
    return (
        dlt.read_stream("calendar_checked")
        .drop("reasons", "raw_record", "source_file")
    )


@dlt.table(
    name="quarantine.calendar",
    comment="Rows rejected from silver.calendar with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_calendar():
    """The calendar rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("calendar_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("calendar").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## regions (SCD Type 2)
# MAGIC Sales districts and the sales region they belong to. Source: `bronze_regions`. One row per `region_id` and version.
# MAGIC
# MAGIC **Quarantine rules:** `region_id` and `sales_region` must be present, because every store and every regional report joins on them.
# MAGIC
# MAGIC **Warn rule:** `sales_region` should be one of the 7 approved regions. The row is still usable, the name is only suspicious.

# COMMAND ----------

regions_quarantine = {
    "completeness_region_id": "region_id IS NOT NULL",
    "completeness_sales_region": "sales_region IS NOT NULL",
}

regions_warn = {
    "validity_sales_region_approved": (
        "sales_region IS NULL OR sales_region IN ("
        "'Canada West', 'Central West', 'Mexico Central', "
        "'Mexico South', 'Mexico West', 'North West', 'South West')"
    ),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### regions: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_regions` as a stream, remove exact duplicate rows and turn every text column into its real type (a value that cannot be converted becomes NULL). Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="regions_typed")
def regions_typed():
    """Regions from Bronze with real types and the broken rules of each row."""
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_regions")
        .dropDuplicates(
            ["region_id", "sales_district", "sales_region"]
        )
        .selectExpr(
            "try_cast(trim(region_id) AS INT) AS region_id",
            "nullif(trim(sales_district), '') AS sales_district",
            "nullif(trim(sales_region), '') AS sales_region",
            "to_json(struct(*)) AS raw_record",
            "_source_file AS source_file",
            "_ingested_at AS ingestion_ts",
        )
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in regions_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in regions_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### regions: steps 2 to 4
# MAGIC **Step 2, `regions_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `regions`:** the Silver table, kept as SCD Type 2. When a row with the same key arrives with a newer `ingestion_ts`, AUTO CDC closes the old row with an `__END_AT` and the new row becomes the current one. The helper columns are left out.
# MAGIC
# MAGIC **Step 4, `quarantine.regions`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="regions_checked", temporary=True)
@dlt.expect_all_or_drop(regions_quarantine)
@dlt.expect_all(regions_warn)
def regions_checked():
    """Rows that passed the regions quarantine rules; warn rules are only counted."""
    return dlt.read_stream("regions_typed")


dlt.create_streaming_table(
    name="regions",
    comment=(
        "Purpose: sales districts and their sales region (SCD2). "
        "Grain: one row per region_id and version. "
        "Source: bronze regions CSV. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py."
    ),
    table_properties={"quality": "silver"},
)

dlt.create_auto_cdc_flow(
    target="regions",
    source="regions_checked",
    keys=["region_id"],
    sequence_by=F.col("ingestion_ts"),
    stored_as_scd_type=2,
    except_column_list=[
        "reasons",
        "raw_record",
        "source_file",
    ],
)


@dlt.table(
    name="quarantine.regions",
    comment="Rows rejected from silver.regions with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_regions():
    """The regions rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("regions_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("regions").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## stores (SCD Type 2)
# MAGIC Store master data. Source: `bronze_stores`. One row per `store_id` and version.
# MAGIC
# MAGIC **Quarantine rules:** `store_id` and `region_id` must be present, and the `region_id` must exist in `silver.regions`. A store without a region cannot be reported by region.
# MAGIC
# MAGIC **Warn rules:** the grocery area is not larger than the total area, the store opened before its last remodel, and the phone number looks like 000-000-0000.

# COMMAND ----------

stores_quarantine = {
    "completeness_store_id": "store_id IS NOT NULL",
    "completeness_region_id": "region_id IS NOT NULL",
    "referential_integrity_region_id": "region_id IS NULL OR coalesce(_in_regions, false)",
}

stores_warn = {
    "consistency_grocery_area_within_total": "grocery_sqft IS NULL OR total_sqft IS NULL OR grocery_sqft <= total_sqft",
    "consistency_opened_before_remodel": "first_opened_date IS NULL OR last_remodel_date IS NULL OR first_opened_date <= last_remodel_date",
    "validity_phone_format": "store_phone IS NULL OR store_phone RLIKE '^[0-9]{3}-[0-9]{3}-[0-9]{4}$'",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### stores: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_stores` as a stream, remove exact duplicate rows and turn every text column into its real type (a value that cannot be converted becomes NULL). Then check which regions exist in Silver. Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="stores_typed")
def stores_typed():
    """Stores from Bronze with real types, the region check and the broken rules of each row."""
    in_regions = (
        dlt.read("regions")
        .select(F.col("region_id").alias("r_id"))
        .distinct()
        .withColumn("_in_regions", F.lit(True))
    )
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_stores")
        .dropDuplicates(
            [
                "store_id", "region_id", "store_type", "store_name", "store_street_address",
                "store_city", "store_state", "store_country", "store_phone",
                "first_opened_date", "last_remodel_date", "total_sqft", "grocery_sqft",
            ]
        )
        .selectExpr(
            "try_cast(trim(store_id) AS INT) AS store_id",
            "try_cast(trim(region_id) AS INT) AS region_id",
            "nullif(trim(store_type), '') AS store_type",
            "nullif(trim(store_name), '') AS store_name",
            "nullif(trim(store_street_address), '') AS store_street_address",
            "nullif(trim(store_city), '') AS store_city",
            "nullif(trim(store_state), '') AS store_state",
            "nullif(trim(store_country), '') AS store_country",
            "nullif(trim(store_phone), '') AS store_phone",
            "CAST(try_to_timestamp(trim(first_opened_date), 'M/d/yyyy') AS DATE) AS first_opened_date",
            "CAST(try_to_timestamp(trim(last_remodel_date), 'M/d/yyyy') AS DATE) AS last_remodel_date",
            "try_cast(trim(total_sqft) AS INT) AS total_sqft",
            "try_cast(trim(grocery_sqft) AS INT) AS grocery_sqft",
            "to_json(struct(*)) AS raw_record",
            "_source_file AS source_file",
            "_ingested_at AS ingestion_ts",
        )
        .join(in_regions, F.col("region_id") == F.col("r_id"), "left")
        .drop("r_id")
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in stores_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in stores_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### stores: steps 2 to 4
# MAGIC **Step 2, `stores_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `stores`:** the Silver table, kept as SCD Type 2. When a row with the same key arrives with a newer `ingestion_ts`, AUTO CDC closes the old row with an `__END_AT` and the new row becomes the current one. The helper columns are left out.
# MAGIC
# MAGIC **Step 4, `quarantine.stores`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="stores_checked", temporary=True)
@dlt.expect_all_or_drop(stores_quarantine)
@dlt.expect_all(stores_warn)
def stores_checked():
    """Rows that passed the stores quarantine rules; warn rules are only counted."""
    return dlt.read_stream("stores_typed")


dlt.create_streaming_table(
    name="stores",
    comment=(
        "Purpose: store master data (SCD2). "
        "Grain: one row per store_id and version. "
        "Source: bronze stores CSV. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py."
    ),
    table_properties={"quality": "silver"},
)

dlt.create_auto_cdc_flow(
    target="stores",
    source="stores_checked",
    keys=["store_id"],
    sequence_by=F.col("ingestion_ts"),
    stored_as_scd_type=2,
    except_column_list=[
        "reasons",
        "raw_record",
        "source_file",
        "_in_regions",
    ],
)


@dlt.table(
    name="quarantine.stores",
    comment="Rows rejected from silver.stores with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_stores():
    """The stores rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("stores_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("stores").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## customers (SCD Type 2, MongoDB)
# MAGIC Customer history. Source: `bronze_customers`. One row per `customer_id` and version; the current row has `__END_AT` empty. Versions are ordered by `last_modified`.
# MAGIC
# MAGIC This table holds personal data (PII). The governance script masks it for everyone except engineers and admins.
# MAGIC
# MAGIC **Quarantine rules:** `customer_id`, `last_modified`, `total_children`, `num_children_at_home` and `customer_country` must be present, and the country must be USA, Canada or Mexico.
# MAGIC
# MAGIC **Warn rules:** plausible birthdate, e-mail format, e-mail and phone present, known member card, account opened after the birthdate.

# COMMAND ----------

customers_quarantine = {
    "completeness_customer_id": "customer_id IS NOT NULL",
    "completeness_last_modified": "last_modified IS NOT NULL",
    "completeness_total_children": "total_children IS NOT NULL",
    "completeness_num_children_at_home": "num_children_at_home IS NOT NULL",
    "completeness_customer_country": "customer_country IS NOT NULL",
    "validity_country_known": "customer_country IS NULL OR customer_country IN ('USA', 'Canada', 'Mexico')",
}

customers_warn = {
    "accuracy_birthdate_plausible": "birthdate IS NULL OR birthdate BETWEEN DATE'1900-01-01' AND current_date()",
    "validity_email_format": "email IS NULL OR email RLIKE '^[^@ ]+@[^@ ]+[.][A-Za-z]{2,}$'",
    "completeness_email": "email IS NOT NULL",
    "completeness_phone": "phone IS NOT NULL",
    "validity_member_card_known": "member_card IS NULL OR member_card IN ('Bronze', 'Silver', 'Golden', 'Normal')",
    "consistency_opened_after_birth": "acct_open_date IS NULL OR birthdate IS NULL OR acct_open_date >= birthdate",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### customers: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_customers` as a stream and turn every text column into its real type (a value that cannot be converted becomes NULL). Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="customers_typed")
def customers_typed():
    """Customers from Bronze (MongoDB) with real types and the broken rules of each row."""
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_customers")
        .selectExpr(
            "try_cast(trim(customer_id) AS INT) AS customer_id",
            "nullif(trim(customer_acct_num), '') AS customer_acct_num",
            "nullif(trim(first_name), '') AS first_name",
            "nullif(trim(last_name), '') AS last_name",
            "nullif(trim(customer_address), '') AS customer_address",
            "nullif(trim(customer_city), '') AS customer_city",
            "nullif(trim(customer_state_province), '') AS customer_state_province",
            "nullif(trim(customer_postal_code), '') AS customer_postal_code",
            "nullif(trim(customer_country), '') AS customer_country",
            """
            coalesce(
                CAST(try_to_timestamp(trim(birthdate), 'yyyy-MM-dd') AS DATE),
                CAST(try_to_timestamp(trim(birthdate), 'M/d/yyyy') AS DATE)
            ) AS birthdate
            """,
            "nullif(trim(marital_status), '') AS marital_status",
            "nullif(trim(yearly_income), '') AS yearly_income",
            "nullif(trim(gender), '') AS gender",
            "try_cast(trim(total_children) AS INT) AS total_children",
            "try_cast(trim(num_children_at_home) AS INT) AS num_children_at_home",
            "nullif(trim(education), '') AS education",
            """
            coalesce(
                CAST(try_to_timestamp(trim(acct_open_date), 'yyyy-MM-dd') AS DATE),
                CAST(try_to_timestamp(trim(acct_open_date), 'M/d/yyyy') AS DATE)
            ) AS acct_open_date
            """,
            "nullif(trim(member_card), '') AS member_card",
            "nullif(trim(occupation), '') AS occupation",
            "nullif(trim(homeowner), '') AS homeowner",
            "nullif(trim(email), '') AS email",
            "nullif(trim(phone), '') AS phone",
            "try_cast(trim(last_modified) AS TIMESTAMP) AS last_modified",
            "to_json(struct(*)) AS raw_record",
            "concat_ws('/', _source_system, _batch_id) AS source_file",
            "_ingested_at AS ingestion_ts",
        )
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in customers_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in customers_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### customers: steps 2 to 4
# MAGIC **Step 2, `customers_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `customers`:** the Silver table, kept as SCD Type 2. When a row with the same key arrives with a newer `last_modified`, AUTO CDC closes the old row with an `__END_AT` and the new row becomes the current one. The helper columns are left out.
# MAGIC
# MAGIC **Step 4, `quarantine.customers`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="customers_checked", temporary=True)
@dlt.expect_all_or_drop(customers_quarantine)
@dlt.expect_all(customers_warn)
def customers_checked():
    """Rows that passed the customers quarantine rules; warn rules are only counted."""
    return dlt.read_stream("customers_typed")


dlt.create_streaming_table(
    name="customers",
    comment=(
        "Purpose: customer history (SCD2), one row per version, the current row has __END_AT empty. "
        "Grain: one row per customer_id and version. "
        "Source: bronze MongoDB customers. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py. "
        "Contains personal data (PII); see the governance script for masks and tags."
    ),
    table_properties={"quality": "silver"},
)

dlt.create_auto_cdc_flow(
    target="customers",
    source="customers_checked",
    keys=["customer_id"],
    sequence_by=F.col("last_modified"),
    stored_as_scd_type=2,
    except_column_list=[
        "reasons",
        "raw_record",
        "source_file",
    ],
)


@dlt.table(
    name="quarantine.customers",
    comment="Rows rejected from silver.customers with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_customers():
    """The customers rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("customers_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("customers").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## products (SCD Type 2, MongoDB)
# MAGIC Product history. Source: `bronze_products`. One row per `product_id` and version; the current row has `__END_AT` empty. Versions are ordered by `last_modified`.
# MAGIC
# MAGIC `recyclable` and `low_fat` become true/false columns. Cost columns are financial data (hidden from analysts in Gold).
# MAGIC
# MAGIC **Quarantine rules:** `product_id`, `last_modified` and `product_retail_price` must be present, and the price must be above 0.
# MAGIC
# MAGIC **Warn rules:** brand and category present, cost not above the price, weight not negative.

# COMMAND ----------

products_quarantine = {
    "completeness_product_id": "product_id IS NOT NULL",
    "completeness_last_modified": "last_modified IS NOT NULL",
    "completeness_product_retail_price": "product_retail_price IS NOT NULL",
    "accuracy_price_positive": "product_retail_price IS NULL OR product_retail_price > 0",
}

products_warn = {
    "completeness_product_brand": "product_brand IS NOT NULL",
    "completeness_product_category": "product_category IS NOT NULL",
    "consistency_cost_not_above_price": "product_cost IS NULL OR product_retail_price IS NULL OR product_cost <= product_retail_price",
    "accuracy_weight_non_negative": "product_weight IS NULL OR product_weight >= 0",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### products: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_products` as a stream and turn every text column into its real type (a value that cannot be converted becomes NULL). Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="products_typed")
def products_typed():
    """Products from Bronze (MongoDB) with real types and the broken rules of each row."""
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_products")
        .selectExpr(
            "try_cast(trim(product_id) AS INT) AS product_id",
            "nullif(trim(product_brand), '') AS product_brand",
            "nullif(trim(product_name), '') AS product_name",
            "nullif(trim(product_sku), '') AS product_sku",
            "try_cast(trim(product_retail_price) AS DECIMAL(10,2)) AS product_retail_price",
            "try_cast(trim(product_cost) AS DECIMAL(10,2)) AS product_cost",
            "try_cast(trim(product_weight) AS DOUBLE) AS product_weight",
            """
            CASE
                WHEN lower(trim(recyclable)) = 'true' OR try_cast(trim(recyclable) AS DOUBLE) = 1 THEN TRUE
                WHEN lower(trim(recyclable)) = 'false' OR try_cast(trim(recyclable) AS DOUBLE) = 0 THEN FALSE
            END AS recyclable
            """,
            """
            CASE
                WHEN lower(trim(low_fat)) = 'true' OR try_cast(trim(low_fat) AS DOUBLE) = 1 THEN TRUE
                WHEN lower(trim(low_fat)) = 'false' OR try_cast(trim(low_fat) AS DOUBLE) = 0 THEN FALSE
            END AS low_fat
            """,
            "nullif(trim(product_category), '') AS product_category",
            "try_cast(trim(last_modified) AS TIMESTAMP) AS last_modified",
            "to_json(struct(*)) AS raw_record",
            "concat_ws('/', _source_system, _batch_id) AS source_file",
            "_ingested_at AS ingestion_ts",
        )
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in products_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in products_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### products: steps 2 to 4
# MAGIC **Step 2, `products_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `products`:** the Silver table, kept as SCD Type 2. When a row with the same key arrives with a newer `last_modified`, AUTO CDC closes the old row with an `__END_AT` and the new row becomes the current one. The helper columns are left out.
# MAGIC
# MAGIC **Step 4, `quarantine.products`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="products_checked", temporary=True)
@dlt.expect_all_or_drop(products_quarantine)
@dlt.expect_all(products_warn)
def products_checked():
    """Rows that passed the products quarantine rules; warn rules are only counted."""
    return dlt.read_stream("products_typed")


dlt.create_streaming_table(
    name="products",
    comment=(
        "Purpose: product history (SCD2), one row per version, the current row has __END_AT empty. "
        "Grain: one row per product_id and version. "
        "Source: bronze MongoDB products. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py. "
        "recyclable and low_fat are true/false columns. Cost columns are financial data."
    ),
    table_properties={"quality": "silver"},
)

dlt.create_auto_cdc_flow(
    target="products",
    source="products_checked",
    keys=["product_id"],
    sequence_by=F.col("last_modified"),
    stored_as_scd_type=2,
    except_column_list=[
        "reasons",
        "raw_record",
        "source_file",
    ],
)


@dlt.table(
    name="quarantine.products",
    comment="Rows rejected from silver.products with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_products():
    """The products rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("products_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("products").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## promotions (SCD Type 2)
# MAGIC Promotions by brand, region and date range. Source: `bronze_promotions`. One row per `promotion_id` and version. An empty `sales_region` means all regions.
# MAGIC
# MAGIC **Quarantine rules:** id, start date, end date and discount must be present, the end date must not be before the start date, and the discount must be above 0 and at most 100.
# MAGIC
# MAGIC **Warn rule:** the brand should exist in `silver.products`. The promotion is kept, it just does not match a product yet.

# COMMAND ----------

promotions_quarantine = {
    "completeness_promotion_id": "promotion_id IS NOT NULL",
    "completeness_start_date": "start_date IS NOT NULL",
    "completeness_end_date": "end_date IS NOT NULL",
    "completeness_discount_pct": "discount_pct IS NOT NULL",
    "consistency_end_not_before_start": "end_date IS NULL OR start_date IS NULL OR end_date >= start_date",
    "accuracy_discount_between_0_and_100": "discount_pct IS NULL OR (discount_pct > 0 AND discount_pct <= 100)",
}

promotions_warn = {
    "referential_integrity_product_brand": "product_brand IS NULL OR coalesce(_in_brands, false)",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### promotions: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_promotions` as a stream, remove exact duplicate rows and turn every text column into its real type (a value that cannot be converted becomes NULL). Then check which brands exist in Silver. Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="promotions_typed")
def promotions_typed():
    """Promotions from Bronze with real types, the brand check and the broken rules of each row."""
    in_brands = (
        dlt.read("products")
        .select(F.col("product_brand").alias("b_name"))
        .distinct()
        .withColumn("_in_brands", F.lit(True))
    )
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_promotions")
        .dropDuplicates(
            [
                "promotion_id", "promotion_name", "promotion_type", "discount_pct",
                "start_date", "end_date", "product_brand", "sales_region",
            ]
        )
        .selectExpr(
            "try_cast(trim(promotion_id) AS INT) AS promotion_id",
            "nullif(trim(promotion_name), '') AS promotion_name",
            "nullif(trim(promotion_type), '') AS promotion_type",
            "try_cast(trim(discount_pct) AS DECIMAL(5,2)) AS discount_pct",
            "CAST(try_to_timestamp(trim(start_date), 'M/d/yyyy') AS DATE) AS start_date",
            "CAST(try_to_timestamp(trim(end_date), 'M/d/yyyy') AS DATE) AS end_date",
            "nullif(trim(product_brand), '') AS product_brand",
            "nullif(trim(sales_region), '') AS sales_region",
            "to_json(struct(*)) AS raw_record",
            "_source_file AS source_file",
            "_ingested_at AS ingestion_ts",
        )
        .join(in_brands, F.col("product_brand") == F.col("b_name"), "left")
        .drop("b_name")
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in promotions_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in promotions_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### promotions: steps 2 to 4
# MAGIC **Step 2, `promotions_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `promotions`:** the Silver table, kept as SCD Type 2. When a row with the same key arrives with a newer `ingestion_ts`, AUTO CDC closes the old row with an `__END_AT` and the new row becomes the current one. The helper columns are left out.
# MAGIC
# MAGIC **Step 4, `quarantine.promotions`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="promotions_checked", temporary=True)
@dlt.expect_all_or_drop(promotions_quarantine)
@dlt.expect_all(promotions_warn)
def promotions_checked():
    """Rows that passed the promotions quarantine rules; warn rules are only counted."""
    return dlt.read_stream("promotions_typed")


dlt.create_streaming_table(
    name="promotions",
    comment=(
        "Purpose: promotions by brand, region and date range (SCD2). "
        "Grain: one row per promotion_id and version. "
        "Source: bronze promotions CSV. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py."
    ),
    table_properties={"quality": "silver"},
)

dlt.create_auto_cdc_flow(
    target="promotions",
    source="promotions_checked",
    keys=["promotion_id"],
    sequence_by=F.col("ingestion_ts"),
    stored_as_scd_type=2,
    except_column_list=[
        "reasons",
        "raw_record",
        "source_file",
        "_in_brands",
    ],
)


@dlt.table(
    name="quarantine.promotions",
    comment="Rows rejected from silver.promotions with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_promotions():
    """The promotions rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("promotions_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("promotions").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## transactions
# MAGIC Historical in-store sales lines. Source: `bronze_transactions` (CSV files on ADLS). One row per sales line, identified by `txn_id` (a hash of the six source values). Online orders are in `silver.online_orders`.
# MAGIC
# MAGIC Two columns exist only in some files, so Bronze must already contain them: `channel` (from September 1998) becomes `checkout_type`, and `qty` is the renamed quantity column of the bad-schema file.
# MAGIC
# MAGIC **Fail rule (stops the update):** `ingestion_ts` must be present. Bronze has to stamp every row, otherwise the lineage is broken.
# MAGIC
# MAGIC **Quarantine rules:** date, product, customer, store and quantity present, date not in the future, quantity above 0, the file did not use the renamed `qty` column, Auto Loader rescued no data, and the product, store and customer exist in Silver.
# MAGIC
# MAGIC **Warn rules:** checkout type is STORE or SELF_CHECKOUT, quantity is not above 100, and the stock date is not after the sale date.

# COMMAND ----------

transactions_quarantine = {
    "completeness_transaction_date": "transaction_date IS NOT NULL",
    "completeness_product_id": "product_id IS NOT NULL",
    "completeness_customer_id": "customer_id IS NOT NULL",
    "completeness_store_id": "store_id IS NOT NULL",
    "accuracy_date_not_in_future": "transaction_date IS NULL OR transaction_date <= current_date()",
    "completeness_quantity": "quantity IS NOT NULL",
    "accuracy_quantity_positive": "quantity IS NULL OR quantity > 0",
    "validity_schema_as_expected": "NOT _renamed_column_seen",
    "validity_no_rescued_data": "_rescued_data IS NULL",
    "referential_integrity_product_id": "product_id IS NULL OR coalesce(_in_products, false)",
    "referential_integrity_store_id": "store_id IS NULL OR coalesce(_in_stores, false)",
    "referential_integrity_customer_id": "customer_id IS NULL OR coalesce(_in_customers, false)",
}

transactions_warn = {
    "validity_checkout_type_known": "checkout_type IS NULL OR checkout_type IN ('STORE', 'SELF_CHECKOUT')",
    "accuracy_quantity_plausible": "quantity IS NULL OR quantity <= 100",
    "consistency_stock_not_after_sale": "stock_date IS NULL OR transaction_date IS NULL OR stock_date <= transaction_date",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### transactions: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_transactions` as a stream, remove exact duplicate rows and turn every text column into its real type (a value that cannot be converted becomes NULL). Then check which products, stores and customers exist in Silver. Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="transactions_typed")
def transactions_typed():
    """Store sales lines from Bronze, de-duplicated, typed, with the foreign-key checks and the broken rules of each row."""
    in_products = (
        dlt.read("products")
        .select(F.col("product_id").alias("p_id"))
        .distinct()
        .withColumn("_in_products", F.lit(True))
    )
    in_stores = (
        dlt.read("stores")
        .select(F.col("store_id").alias("s_id"))
        .distinct()
        .withColumn("_in_stores", F.lit(True))
    )
    in_customers = (
        dlt.read("customers")
        .select(F.col("customer_id").alias("c_id"))
        .distinct()
        .withColumn("_in_customers", F.lit(True))
    )
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_transactions")
        .dropDuplicates(
            ["transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity"]
        )
        .selectExpr(
            """
            sha2(
                concat_ws('|',
                    coalesce(trim(transaction_date), ''),
                    coalesce(trim(stock_date), ''),
                    coalesce(trim(product_id), ''),
                    coalesce(trim(customer_id), ''),
                    coalesce(trim(store_id), ''),
                    coalesce(trim(quantity), '')
                ),
                256
            ) AS txn_id
            """,
            "CAST(try_to_timestamp(trim(transaction_date), 'M/d/yyyy') AS DATE) AS transaction_date",
            "CAST(try_to_timestamp(trim(stock_date), 'M/d/yyyy') AS DATE) AS stock_date",
            "try_cast(trim(product_id) AS INT) AS product_id",
            "try_cast(trim(customer_id) AS INT) AS customer_id",
            "try_cast(trim(store_id) AS INT) AS store_id",
            "try_cast(trim(quantity) AS INT) AS quantity",
            "upper(nullif(trim(channel), '')) AS checkout_type",
            "(nullif(trim(quantity), '') IS NULL AND nullif(trim(qty), '') IS NOT NULL) AS _renamed_column_seen",
            "nullif(trim(_rescued_data), '') AS _rescued_data",
            "to_json(struct(*)) AS raw_record",
            "_source_file AS source_file",
            "_ingested_at AS ingestion_ts",
        )
        .join(in_products, F.col("product_id") == F.col("p_id"), "left")
        .drop("p_id")
        .join(in_stores, F.col("store_id") == F.col("s_id"), "left")
        .drop("s_id")
        .join(in_customers, F.col("customer_id") == F.col("c_id"), "left")
        .drop("c_id")
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in transactions_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in transactions_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### transactions: steps 2 to 4
# MAGIC **Step 2, `transactions_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `transactions`:** the Silver table. The rows that passed, without the helper columns.
# MAGIC
# MAGIC **Step 4, `quarantine.transactions`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="transactions_checked", temporary=True)
@dlt.expect_all_or_fail({"lineage_ingestion_ts": "ingestion_ts IS NOT NULL"})
@dlt.expect_all_or_drop(transactions_quarantine)
@dlt.expect_all(transactions_warn)
def transactions_checked():
    """Rows that passed the transactions quarantine rules; warn rules are only counted."""
    return dlt.read_stream("transactions_typed")


@dlt.table(
    name="transactions",
    comment=(
        "Purpose: historical in-store sales lines. "
        "Grain: one row per store sales line (txn_id). "
        "Source: bronze transactions CSV (ADLS). "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py. "
        "Online orders are in silver.online_orders."
    ),
    table_properties={"quality": "silver"},
)
def silver_transactions():
    """The transactions rows that passed, without the helper columns."""
    return (
        dlt.read_stream("transactions_checked")
        .drop(
            "reasons", "raw_record", "_renamed_column_seen", "_rescued_data",
            "_in_products", "_in_stores", "_in_customers",
        )
    )


@dlt.table(
    name="quarantine.transactions",
    comment="Rows rejected from silver.transactions with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_transactions():
    """The transactions rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("transactions_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("transactions").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## returns
# MAGIC Returned items by store and day. Source: `bronze_returns`. One row per return line, identified by `return_id` (a hash of the five source values).
# MAGIC
# MAGIC `return_reason` is stored in upper case. A blank or unknown reason is stored as `UNKNOWN`; the original text stays in `return_reason_raw` while the rules run.
# MAGIC
# MAGIC **Quarantine rules:** date, product, store and quantity present, date not in the future, quantity above 0, Auto Loader rescued no data, and the product and store exist in Silver.
# MAGIC
# MAGIC **Warn rules:** a reason is given, and it is one of DAMAGED, EXPIRED, QUALITY, WRONG_ITEM or CHANGED_MIND.

# COMMAND ----------

returns_quarantine = {
    "completeness_return_date": "return_date IS NOT NULL",
    "completeness_product_id": "product_id IS NOT NULL",
    "completeness_store_id": "store_id IS NOT NULL",
    "completeness_quantity": "quantity IS NOT NULL",
    "accuracy_date_not_in_future": "return_date IS NULL OR return_date <= current_date()",
    "accuracy_quantity_positive": "quantity IS NULL OR quantity > 0",
    "validity_no_rescued_data": "_rescued_data IS NULL",
    "referential_integrity_product_id": "product_id IS NULL OR coalesce(_in_products, false)",
    "referential_integrity_store_id": "store_id IS NULL OR coalesce(_in_stores, false)",
}

returns_warn = {
    "completeness_return_reason_raw": "return_reason_raw IS NOT NULL",
    "validity_reason_known": "return_reason_raw IS NULL OR upper(return_reason_raw) IN ('DAMAGED', 'EXPIRED', 'QUALITY', 'WRONG_ITEM', 'CHANGED_MIND')",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### returns: step 1, type the columns and list the broken rules
# MAGIC Read `bronze_returns` as a stream, remove exact duplicate rows and turn every text column into its real type (a value that cannot be converted becomes NULL). Then check which products and stores exist in Silver. Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="returns_typed")
def returns_typed():
    """Returned items from Bronze, de-duplicated, typed, with the foreign-key checks and the broken rules of each row."""
    in_products = (
        dlt.read("products")
        .select(F.col("product_id").alias("p_id"))
        .distinct()
        .withColumn("_in_products", F.lit(True))
    )
    in_stores = (
        dlt.read("stores")
        .select(F.col("store_id").alias("s_id"))
        .distinct()
        .withColumn("_in_stores", F.lit(True))
    )
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_returns")
        .dropDuplicates(
            ["return_date", "product_id", "store_id", "quantity", "return_reason"]
        )
        .selectExpr(
            """
            sha2(
                concat_ws('|',
                    coalesce(trim(return_date), ''),
                    coalesce(trim(product_id), ''),
                    coalesce(trim(store_id), ''),
                    coalesce(trim(quantity), ''),
                    coalesce(trim(return_reason), '')
                ),
                256
            ) AS return_id
            """,
            "CAST(try_to_timestamp(trim(return_date), 'M/d/yyyy') AS DATE) AS return_date",
            "try_cast(trim(product_id) AS INT) AS product_id",
            "try_cast(trim(store_id) AS INT) AS store_id",
            "try_cast(trim(quantity) AS INT) AS quantity",
            """
            CASE
                WHEN upper(trim(return_reason)) IN ('DAMAGED', 'EXPIRED', 'QUALITY', 'WRONG_ITEM', 'CHANGED_MIND') THEN upper(trim(return_reason))
                ELSE 'UNKNOWN'
            END AS return_reason
            """,
            "nullif(trim(return_reason), '') AS return_reason_raw",
            "nullif(trim(_rescued_data), '') AS _rescued_data",
            "to_json(struct(*)) AS raw_record",
            "_source_file AS source_file",
            "_ingested_at AS ingestion_ts",
        )
        .join(in_products, F.col("product_id") == F.col("p_id"), "left")
        .drop("p_id")
        .join(in_stores, F.col("store_id") == F.col("s_id"), "left")
        .drop("s_id")
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in returns_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in returns_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### returns: steps 2 to 4
# MAGIC **Step 2, `returns_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `returns`:** the Silver table. The rows that passed, without the helper columns.
# MAGIC
# MAGIC **Step 4, `quarantine.returns`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="returns_checked", temporary=True)
@dlt.expect_all_or_drop(returns_quarantine)
@dlt.expect_all(returns_warn)
def returns_checked():
    """Rows that passed the returns quarantine rules; warn rules are only counted."""
    return dlt.read_stream("returns_typed")


@dlt.table(
    name="returns",
    comment=(
        "Purpose: returned items by store and day. "
        "Grain: one row per return line (return_id). "
        "Source: bronze returns CSV. "
        "Owner: Silver team. "
        "Quality: rules in silver_batch.py. "
        "return_reason is upper case; blank or unknown reasons are stored as UNKNOWN."
    ),
    table_properties={"quality": "silver"},
)
def silver_returns():
    """The returns rows that passed, without the helper columns."""
    return (
        dlt.read_stream("returns_checked")
        .drop(
            "reasons", "raw_record", "return_reason_raw", "_rescued_data",
            "_in_products", "_in_stores",
        )
    )


@dlt.table(
    name="quarantine.returns",
    comment="Rows rejected from silver.returns with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_returns():
    """The returns rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("returns_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("returns").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )
