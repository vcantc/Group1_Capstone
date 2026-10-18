"""Silver, part 1 (same pipeline as silver_mongo.py and silver_kafka.py): calendar, regions, stores, promotions, transactions, returns (from the CSV Bronze tables).

Each table: typed columns -> rules (quarantine / warn, see rules.py) -> clean table silver.<name> + quarantine.<name>.
Pipeline settings: root folder 02_silver, source folders batch/ and streaming/, configuration source_catalog.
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

import dlt
from pyspark.sql import functions as F

from rules import base_stage, describe, keep_latest, known_flag, meta, publish, sql_list, typed

SALES_REGIONS = ("Canada West", "Central West", "Mexico Central", "Mexico South", "Mexico West", "North West", "South West")
RETURN_REASONS = ("DAMAGED", "EXPIRED", "QUALITY", "WRONG_ITEM", "CHANGED_MIND")
MAX_PLAUSIBLE_QUANTITY = 100

# ----------------------------------------------------------------------------- calendar
CALENDAR = {"date": "date"}

publish("calendar",
        stage=lambda: typed(base_stage("calendar", list(CALENDAR)), CALENDAR),
        quarantine={"cal_date_valid": "`date` IS NOT NULL"},
        warn={},
        select=lambda d: d.select(*CALENDAR, *meta()),
        keep=lambda d: keep_latest(d, ["date"]),
        comment=describe("One row per calendar day.", "one row per date", "bronze calendar CSV"))

# ----------------------------------------------------------------------------- regions
REGIONS = {"region_id": "int", "sales_district": "text", "sales_region": "text"}

publish("regions",
        stage=lambda: typed(base_stage("regions", list(REGIONS)), REGIONS),
        quarantine={"region_id_valid": "region_id IS NOT NULL",
                    "region_sales_region_present": "sales_region IS NOT NULL"},
        warn={"region_sales_region_known": f"sales_region IS NULL OR sales_region IN ({sql_list(SALES_REGIONS)})"},
        select=lambda d: d.select(*REGIONS, *meta()),
        keep=lambda d: keep_latest(d, ["region_id"]),
        comment=describe("Sales districts and their sales region.", "one row per region_id (latest version)", "bronze regions CSV"))

# ----------------------------------------------------------------------------- stores
STORES = {"store_id": "int", "region_id": "int", "store_type": "text", "store_name": "text", "store_street_address": "text",
          "store_city": "text", "store_state": "text", "store_country": "text", "store_phone": "text",
          "first_opened_date": "date", "last_remodel_date": "date", "total_sqft": "int", "grocery_sqft": "int"}


def stores_stage():
    s = typed(base_stage("stores", list(STORES)), STORES)
    return known_flag(s, "region_id", dlt.read("regions"), "region_id", "_region_known")


publish("stores", stores_stage,
        quarantine={"store_id_valid": "store_id IS NOT NULL",
                    "store_region_known": "_region_known"},
        warn={"store_area_consistent": "grocery_sqft IS NULL OR total_sqft IS NULL OR grocery_sqft <= total_sqft",
              "store_dates_consistent": "first_opened_date IS NULL OR last_remodel_date IS NULL OR first_opened_date <= last_remodel_date",
              "store_phone_valid": "store_phone IS NULL OR store_phone RLIKE '^[0-9]{3}-[0-9]{3}-[0-9]{4}$'"},
        select=lambda d: d.select(*STORES, *meta()),
        keep=lambda d: keep_latest(d, ["store_id"]),
        comment=describe("Store master data.", "one row per store_id (latest version)", "bronze stores CSV"))

# ----------------------------------------------------------------------------- promotions
PROMOTIONS = {"promotion_id": "int", "promotion_name": "text", "promotion_type": "text", "discount_pct": "decimal(5,2)",
              "start_date": "date", "end_date": "date", "product_brand": "text", "sales_region": "text"}   # sales_region NULL = all


def promotions_stage():
    s = typed(base_stage("promotions", list(PROMOTIONS)), PROMOTIONS)
    brands = dlt.read("products").select("product_brand").where("product_brand IS NOT NULL")
    s = known_flag(s, "product_brand", brands, "product_brand", "_brand_known")
    # overlap with a promotion of a lower id for the same brand and region
    s = s.withColumn("_row_key", F.concat_ws("|", *[F.coalesce(F.col(f"_raw_{c}"), F.lit("")) for c in PROMOTIONS]))
    other = s.select(F.col("promotion_id").alias("_o_id"), F.col("product_brand").alias("_o_brand"),
                     F.col("sales_region").alias("_o_region"), F.col("start_date").alias("_o_start"), F.col("end_date").alias("_o_end"))
    overlap = ((F.col("product_brand") == F.col("_o_brand")) & F.col("sales_region").eqNullSafe(F.col("_o_region"))
               & (F.col("promotion_id") > F.col("_o_id")) & (F.col("start_date") <= F.col("_o_end"))
               & (F.col("end_date") >= F.col("_o_start")))
    hit = s.join(other, overlap).groupBy(F.col("_row_key").alias("_hit_key")).agg(F.max(F.lit(True)).alias("_hit"))
    return (s.join(hit, F.col("_row_key") == F.col("_hit_key"), "left")
             .withColumn("_overlaps_earlier_promo", F.coalesce(F.col("_hit"), F.lit(False))))


publish("promotions", promotions_stage,
        quarantine={"promo_id_valid": "promotion_id IS NOT NULL",
                    "promo_dates_ordered": "start_date IS NOT NULL AND end_date IS NOT NULL AND end_date >= start_date",
                    "promo_discount_valid": "discount_pct > 0 AND discount_pct <= 100"},
        warn={"promo_brand_known": "_brand_known",
              "promo_no_overlap": "NOT _overlaps_earlier_promo"},
        select=lambda d: d.select(*PROMOTIONS, *meta()),
        keep=lambda d: keep_latest(d, ["promotion_id"]),
        comment=describe("Promotions by brand, region and date range.", "one row per promotion_id (latest version)", "bronze promotions CSV"))

# ----------------------------------------------------------------------------- transactions
TXN = {"transaction_date": "date", "stock_date": "date", "product_id": "int", "customer_id": "int", "store_id": "int", "quantity": "int"}


def transactions_stage():
    # qty = the renamed quantity column of the bad-schema file; channel = the column that appears from Sept 1998
    s = typed(base_stage("transactions", list(TXN), optional=("qty", "channel")), TXN)
    s = (s.withColumn("checkout_type", F.upper(F.col("_raw_channel")))
          .withColumn("_renamed_column_seen", F.col("_raw_quantity").isNull() & F.col("_raw_qty").isNotNull())
          .withColumn("txn_id", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(f"_raw_{c}"), F.lit("")) for c in TXN]), 256)))
    s = known_flag(s, "product_id", dlt.read("products"), "product_id", "_product_known")
    s = known_flag(s, "store_id", dlt.read("stores"), "store_id", "_store_known")
    return known_flag(s, "customer_id", dlt.read("customers_changes"), "customer_id", "_customer_known")


publish("transactions", transactions_stage,
        quarantine={"txn_date_valid": "transaction_date IS NOT NULL",
                    "txn_date_not_future": "transaction_date IS NULL OR transaction_date <= current_date()",
                    "txn_keys_present": "product_id IS NOT NULL AND customer_id IS NOT NULL AND store_id IS NOT NULL",
                    "txn_quantity_positive": "quantity > 0",
                    "txn_product_known": "product_id IS NULL OR _product_known",
                    "txn_store_known": "store_id IS NULL OR _store_known",
                    "txn_customer_known": "customer_id IS NULL OR _customer_known",
                    "txn_schema_contract": "NOT _renamed_column_seen",     # file whose quantity column was renamed to qty
                    "txn_not_rescued": "_rescued_data IS NULL"},            # Auto Loader could not fit a value to the schema
        warn={"txn_checkout_type_valid": "checkout_type IS NULL OR checkout_type IN ('STORE','SELF_CHECKOUT')",
              "txn_quantity_plausible": f"quantity IS NULL OR quantity <= {MAX_PLAUSIBLE_QUANTITY}",
              "txn_stock_not_after_sale": "stock_date IS NULL OR transaction_date IS NULL OR stock_date <= transaction_date"},
        select=lambda d: d.select("txn_id", *TXN, "checkout_type", *meta(with_file=True)),
        comment=describe("Historical in-store sales lines.", "one row per store sales line (txn_id)",
                         "bronze transactions CSV (ADLS)", "Online orders are in silver.online_orders."))

# ----------------------------------------------------------------------------- returns
RETURNS = {"return_date": "date", "product_id": "int", "store_id": "int", "quantity": "int", "return_reason": "text"}


def returns_stage():
    s = typed(base_stage("returns", list(RETURNS)), RETURNS).withColumnRenamed("return_reason", "return_reason_raw")
    s = s.withColumn("return_id", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(f"_raw_{c}"), F.lit("")) for c in RETURNS]), 256))
    s = known_flag(s, "product_id", dlt.read("products"), "product_id", "_product_known")
    s = known_flag(s, "store_id", dlt.read("stores"), "store_id", "_store_known")
    sold = (dlt.read("transactions").groupBy("product_id", "store_id")
            .agg(F.min("transaction_date").alias("first_sale_date"), F.sum("quantity").alias("sold_qty")))
    return s.join(F.broadcast(sold), ["product_id", "store_id"], "left")


def returns_select(d):
    ok = F.upper(F.col("return_reason_raw")).isin(*RETURN_REASONS)
    return d.select("return_id", "return_date", "product_id", "store_id", "quantity",
                    F.when(ok, F.upper(F.col("return_reason_raw"))).otherwise("UNKNOWN").alias("return_reason"),
                    *meta(with_file=True))


publish("returns", returns_stage,
        quarantine={"ret_date_valid": "return_date IS NOT NULL",
                    "ret_date_not_future": "return_date IS NULL OR return_date <= current_date()",
                    "ret_keys_present": "product_id IS NOT NULL AND store_id IS NOT NULL",
                    "ret_quantity_positive": "quantity > 0",
                    "ret_product_known": "product_id IS NULL OR _product_known",
                    "ret_store_known": "store_id IS NULL OR _store_known",
                    "ret_not_before_first_sale": "first_sale_date IS NULL OR return_date IS NULL OR return_date >= first_sale_date",
                    "ret_not_rescued": "_rescued_data IS NULL"},
        warn={"ret_has_matching_sale": "first_sale_date IS NOT NULL OR NOT (_product_known AND _store_known)",
              "ret_quantity_within_sold": "sold_qty IS NULL OR quantity IS NULL OR quantity <= sold_qty",
              "ret_reason_present": "return_reason_raw IS NOT NULL",
              "ret_reason_known": f"return_reason_raw IS NULL OR upper(return_reason_raw) IN ({sql_list(RETURN_REASONS)})"},
        select=returns_select,
        comment=describe("Returned items by store and day.", "one row per return line (return_id)", "bronze returns CSV",
                         "return_reason is UPPER case; blank or unknown reasons are stored as UNKNOWN."))
