"""Silver batch pipeline, part 1 (same pipeline as silver_mongo.py): CSV datasets as streaming tables.

calendar, regions, stores, promotions, transactions, returns. Each: typed columns, KPI rules (rules.py), silver.<name> + quarantine.<name>.
Pipeline `silver_batch`: root folder 02_silver, source files batch/silver_mongo.py and batch/silver_batch.py, configuration source_catalog.
It also publishes logging.dq_metrics_batch (last line).
"""
import os
import sys

try:  # lets the pipeline import rules.py from the parent folder
    _here = os.path.dirname(os.path.abspath(__file__))
    for _p in (_here, os.path.dirname(_here)):
        if _p not in sys.path:
            sys.path.append(_p)
except NameError:
    pass

from pyspark.sql import functions as F

from rules import WARN, accurate, bronze_stream, complete, consistent, describe, publish, publish_metrics, sql_list, typed, valid

SALES_REGIONS = ("Canada West", "Central West", "Mexico Central", "Mexico South", "Mexico West", "North West", "South West")
RETURN_REASONS = ("DAMAGED", "EXPIRED", "QUALITY", "WRONG_ITEM", "CHANGED_MIND")

# ----------------------------------------------------------------------------- calendar
CALENDAR = {"date": "date"}
publish("calendar", "calendar", lambda: typed(bronze_stream("calendar", list(CALENDAR)), CALENDAR), list(CALENDAR),
        complete("date"),
        comment=describe("One row per calendar day.", "one row per date", "bronze calendar CSV"))

# ----------------------------------------------------------------------------- regions
REGIONS = {"region_id": "int", "sales_district": "text", "sales_region": "text"}
publish("regions", "regions", lambda: typed(bronze_stream("regions", list(REGIONS)), REGIONS), list(REGIONS),
        complete("region_id", "sales_region") + valid("sales_region_approved", f"sales_region IN ({sql_list(SALES_REGIONS)})", WARN),
        scd2={"keys": ["region_id"], "sequence": "ingestion_ts"},
        comment=describe("Sales districts and their sales region (SCD2).", "one row per region_id and version", "bronze regions CSV"))

# ----------------------------------------------------------------------------- stores
STORES = {"store_id": "int", "region_id": "int", "store_type": "text", "store_name": "text", "store_street_address": "text",
          "store_city": "text", "store_state": "text", "store_country": "text", "store_phone": "text",
          "first_opened_date": "date", "last_remodel_date": "date", "total_sqft": "int", "grocery_sqft": "int"}
publish("stores", "stores", lambda: typed(bronze_stream("stores", list(STORES)), STORES), list(STORES),
        complete("store_id", "region_id")
        + consistent("grocery_area_within_total", "grocery_sqft <= total_sqft", WARN)
        + consistent("opened_before_remodel", "first_opened_date <= last_remodel_date", WARN)
        + valid("phone_format", "store_phone RLIKE '^[0-9]{3}-[0-9]{3}-[0-9]{4}$'", WARN),
        refs={"region_id": ("regions", "region_id")},
        scd2={"keys": ["store_id"], "sequence": "ingestion_ts"},
        comment=describe("Store master data (SCD2).", "one row per store_id and version", "bronze stores CSV"))

# ----------------------------------------------------------------------------- promotions
PROMOTIONS = {"promotion_id": "int", "promotion_name": "text", "promotion_type": "text", "discount_pct": "decimal(5,2)",
              "start_date": "date", "end_date": "date", "product_brand": "text", "sales_region": "text"}   # sales_region NULL = all
publish("promotions", "promotions", lambda: typed(bronze_stream("promotions", list(PROMOTIONS)), PROMOTIONS), list(PROMOTIONS),
        complete("promotion_id", "start_date", "end_date", "discount_pct")
        + consistent("end_not_before_start", "end_date >= start_date")
        + accurate("discount_between_0_and_100", "discount_pct > 0 AND discount_pct <= 100"),
        refs={"product_brand": ("products", "product_brand", WARN)},
        scd2={"keys": ["promotion_id"], "sequence": "ingestion_ts"},
        comment=describe("Promotions by brand, region and date range (SCD2).", "one row per promotion_id and version", "bronze promotions CSV"))

# ----------------------------------------------------------------------------- transactions
TXN = {"transaction_date": "date", "stock_date": "date", "product_id": "int", "customer_id": "int", "store_id": "int", "quantity": "int"}


def transactions():
    # qty = the renamed quantity column of the bad-schema file; channel = the column that appears from Sept 1998
    s = typed(bronze_stream("transactions", list(TXN), optional=("qty", "channel"), key=list(TXN)), TXN)
    return (s.withColumn("checkout_type", F.upper(F.col("_raw_channel")))
             .withColumn("_renamed_column_seen", F.col("_raw_quantity").isNull() & F.col("_raw_qty").isNotNull())
             .withColumn("txn_id", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(f"_raw_{c}"), F.lit("")) for c in TXN]), 256)))


publish("transactions", "transactions", transactions, ["txn_id", *TXN, "checkout_type"],
        complete("transaction_date", "product_id", "customer_id", "store_id")
        + accurate("date_not_in_future", "transaction_date <= current_date()")
        + complete("quantity") + accurate("quantity_positive", "quantity > 0")
        + valid("schema_as_expected", "NOT _renamed_column_seen")        # file whose quantity column was renamed to qty
        + valid("no_rescued_data", "_rescued_data IS NULL")              # Auto Loader could not fit a value to the schema
        + valid("checkout_type_known", "checkout_type IN ('STORE','SELF_CHECKOUT')", WARN)
        + accurate("quantity_plausible", "quantity <= 100", WARN)
        + consistent("stock_not_after_sale", "stock_date <= transaction_date", WARN),
        refs={"product_id": ("products", "product_id"), "store_id": ("stores", "store_id"),
              "customer_id": ("customers", "customer_id")},
        with_file=True,
        comment=describe("Historical in-store sales lines.", "one row per store sales line (txn_id)",
                         "bronze transactions CSV (ADLS)", "Online orders are in silver.online_orders."))

# ----------------------------------------------------------------------------- returns
RETURNS = {"return_date": "date", "product_id": "int", "store_id": "int", "quantity": "int", "return_reason": "text"}


def returns():
    return typed(bronze_stream("returns", list(RETURNS)), RETURNS).withColumnRenamed("return_reason", "return_reason_raw") \
        .withColumn("return_id", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(f"_raw_{c}"), F.lit("")) for c in RETURNS]), 256))


# an unknown or blank reason is stored as UNKNOWN
reason = F.when(F.upper("return_reason_raw").isin(*RETURN_REASONS), F.upper("return_reason_raw")).otherwise("UNKNOWN").alias("return_reason")
publish("returns", "returns", returns, ["return_id", "return_date", "product_id", "store_id", "quantity", reason],
        complete("return_date", "product_id", "store_id", "quantity")
        + accurate("date_not_in_future", "return_date <= current_date()")
        + accurate("quantity_positive", "quantity > 0")
        + valid("no_rescued_data", "_rescued_data IS NULL")
        + complete("return_reason_raw", action=WARN)
        + valid("reason_known", f"upper(return_reason_raw) IN ({sql_list(RETURN_REASONS)})", WARN),
        refs={"product_id": ("products", "product_id"), "store_id": ("stores", "store_id")},
        with_file=True,
        comment=describe("Returned items by store and day.", "one row per return line (return_id)", "bronze returns CSV",
                         "return_reason is UPPER case; blank or unknown reasons are stored as UNKNOWN."))

publish_metrics("batch")   # logging.dq_metrics_batch: rule counts of this pipeline's tables