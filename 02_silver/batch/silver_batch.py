"""Silver, batch pipeline, part 1: CSV datasets from ADLS (calendar, regions, stores, promotions, transactions, returns).

Every dataset goes through rules.publish(): stage -> checked (expectations) -> clean table + quarantine table.
Customers and products (MongoDB) are in silver_mongo.py in the same pipeline, because the foreign key rules need them.
"""
import os
import sys

try:  # lets the pipeline import rules.py when it sits in the parent folder
    _here = os.path.dirname(os.path.abspath(__file__))
    for _p in (_here, os.path.dirname(_here)):
        if _p not in sys.path:
            sys.path.append(_p)
except NameError:
    pass

import dlt
from pyspark.sql import functions as F

from rules import (KNOWN_RETURN_REASONS, base_stage, describe, keep_one_per_key, known_flag, publish, row_hash,
                   to_date_mdy, to_decimal, to_int)

LINEAGE = ["_source_file", "_ingested_at", "_dq_flags"]


# ----------------------------------------------------------------------------- calendar
CALENDAR_RAW = ["date"]


def calendar_stage():
    return base_stage("calendar", CALENDAR_RAW).withColumn("date", to_date_mdy("_raw_date"))


publish("calendar", calendar_stage, CALENDAR_RAW,
        project=lambda d: d.select("date", *LINEAGE),
        keep=lambda d: keep_one_per_key(d, ["date"]),
        table="calendar",
        comment=describe("One row per calendar day.", "one row per date", "bronze calendar CSV"))


# ----------------------------------------------------------------------------- regions
REGIONS_RAW = ["region_id", "sales_district", "sales_region"]


def regions_stage():
    return (base_stage("regions", REGIONS_RAW)
            .withColumn("region_id", to_int("_raw_region_id"))
            .withColumn("sales_district", F.col("_raw_sales_district"))
            .withColumn("sales_region", F.col("_raw_sales_region")))


publish("regions", regions_stage, REGIONS_RAW,
        project=lambda d: d.select("region_id", "sales_district", "sales_region", *LINEAGE),
        keep=lambda d: keep_one_per_key(d, ["region_id"]),
        table="regions",
        comment=describe("Sales districts and their sales region.", "one row per region_id (latest version)", "bronze regions CSV"))


# ----------------------------------------------------------------------------- stores
STORES_RAW = ["store_id", "region_id", "store_type", "store_name", "store_street_address", "store_city", "store_state",
              "store_country", "store_phone", "first_opened_date", "last_remodel_date", "total_sqft", "grocery_sqft"]
STORES_OUT = ["store_id", "region_id", "store_type", "store_name", "store_street_address", "store_city", "store_state",
              "store_country", "store_phone", "first_opened_date", "last_remodel_date", "total_sqft", "grocery_sqft"]


def stores_stage():
    s = base_stage("stores", STORES_RAW)
    for c in ("store_id", "region_id", "total_sqft", "grocery_sqft"):
        s = s.withColumn(c, to_int(f"_raw_{c}"))
    for c in ("first_opened_date", "last_remodel_date"):
        s = s.withColumn(c, to_date_mdy(f"_raw_{c}"))
    for c in ("store_type", "store_name", "store_street_address", "store_city", "store_state", "store_country", "store_phone"):
        s = s.withColumn(c, F.col(f"_raw_{c}"))
    return known_flag(s, "region_id", dlt.read("regions"), "region_id", "_region_known")


publish("stores", stores_stage, STORES_RAW,
        project=lambda d: d.select(*STORES_OUT, *LINEAGE),
        keep=lambda d: keep_one_per_key(d, ["store_id"]),
        table="stores",
        comment=describe("Store master data.", "one row per store_id (latest version)", "bronze stores CSV"))


# ----------------------------------------------------------------------------- promotions
PROMOS_RAW = ["promotion_id", "promotion_name", "promotion_type", "discount_pct", "start_date", "end_date",
              "product_brand", "sales_region"]
PROMOS_OUT = ["promotion_id", "promotion_name", "promotion_type", "discount_pct", "start_date", "end_date",
              "product_brand", "sales_region"]


def promotions_stage():
    s = base_stage("promotions", PROMOS_RAW)
    s = (s.withColumn("promotion_id", to_int("_raw_promotion_id"))
          .withColumn("promotion_name", F.col("_raw_promotion_name"))
          .withColumn("promotion_type", F.col("_raw_promotion_type"))
          .withColumn("discount_pct", to_decimal("_raw_discount_pct", 5, 2))
          .withColumn("start_date", to_date_mdy("_raw_start_date"))
          .withColumn("end_date", to_date_mdy("_raw_end_date"))
          .withColumn("product_brand", F.col("_raw_product_brand"))
          .withColumn("sales_region", F.col("_raw_sales_region")))   # NULL = all regions
    # brand must exist among the products
    brands = dlt.read("products").select("product_brand").where("product_brand IS NOT NULL").distinct()
    s = known_flag(s, "product_brand", brands, "product_brand", "_brand_known")
    # overlap with an earlier promotion (lower id) for the same brand and region
    o = s.select(F.col("promotion_id").alias("_o_id"), F.col("product_brand").alias("_o_brand"),
                 F.col("sales_region").alias("_o_region"), F.col("start_date").alias("_o_start"),
                 F.col("end_date").alias("_o_end"))
    cond = ((s["product_brand"] == o["_o_brand"]) & (s["sales_region"].eqNullSafe(o["_o_region"]))
            & (s["promotion_id"] > o["_o_id"]) & (s["start_date"] <= o["_o_end"]) & (s["end_date"] >= o["_o_start"]))
    hit = (s.join(o, cond).select(s["_raw_promotion_id"].alias("_hit_raw_id"), s["_raw_start_date"].alias("_hit_raw_start"),
                                  s["_raw_product_brand"].alias("_hit_raw_brand"), s["_raw_sales_region"].alias("_hit_raw_region"))
           .distinct().withColumn("_hit", F.lit(True)))
    j = s.join(hit, (s["_raw_promotion_id"].eqNullSafe(hit["_hit_raw_id"])) & (s["_raw_start_date"].eqNullSafe(hit["_hit_raw_start"]))
               & (s["_raw_product_brand"].eqNullSafe(hit["_hit_raw_brand"])) & (s["_raw_sales_region"].eqNullSafe(hit["_hit_raw_region"])),
               "left")
    return (j.withColumn("_overlaps_earlier_promo", F.coalesce(F.col("_hit"), F.lit(False)))
             .drop("_hit", "_hit_raw_id", "_hit_raw_start", "_hit_raw_brand", "_hit_raw_region"))


publish("promotions", promotions_stage, PROMOS_RAW,
        project=lambda d: d.select(*PROMOS_OUT, *LINEAGE),
        keep=lambda d: keep_one_per_key(d, ["promotion_id"]),
        table="promotions",
        comment=describe("Promotions by brand, region and date range.", "one row per promotion_id (latest version)",
                         "bronze promotions CSV"))


# ----------------------------------------------------------------------------- transactions
TXN_RAW = ["transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity"]
TXN_OUT = ["txn_id", "transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity", "checkout_type"]


def transactions_stage():
    # qty = the renamed quantity column of the bad-schema file; channel = the column that appears from Sept 1998
    s = base_stage("transactions", TXN_RAW, extra_raw=("qty", "channel"))
    s = (s.withColumn("transaction_date", to_date_mdy("_raw_transaction_date"))
          .withColumn("stock_date", to_date_mdy("_raw_stock_date"))
          .withColumn("product_id", to_int("_raw_product_id"))
          .withColumn("customer_id", to_int("_raw_customer_id"))
          .withColumn("store_id", to_int("_raw_store_id"))
          .withColumn("quantity", to_int("_raw_quantity"))
          .withColumn("checkout_type", F.upper(F.col("_raw_channel")))
          .withColumn("_renamed_column_seen", F.col("_raw_quantity").isNull() & F.col("_raw_qty").isNotNull())
          .withColumn("txn_id", row_hash(*[F.col(f"_raw_{c}") for c in TXN_RAW])))
    s = known_flag(s, "product_id", dlt.read("products"), "product_id", "_product_known")
    s = known_flag(s, "store_id", dlt.read("stores"), "store_id", "_store_known")
    return known_flag(s, "customer_id", dlt.read("customers_changes"), "customer_id", "_customer_known")


publish("transactions", transactions_stage, TXN_RAW,
        project=lambda d: d.select(*TXN_OUT, *LINEAGE),
        table="transactions",
        comment=describe("Historical in-store sales lines.", "one row per store sales line (txn_id)",
                         "bronze transactions CSV (ADLS)", "Online orders are in silver.online_orders."))


# ----------------------------------------------------------------------------- returns
RET_RAW = ["return_date", "product_id", "store_id", "quantity", "return_reason"]
RET_OUT = ["return_id", "return_date", "product_id", "store_id", "quantity", "return_reason"]


def returns_stage():
    s = base_stage("returns", RET_RAW)
    s = (s.withColumn("return_date", to_date_mdy("_raw_return_date"))
          .withColumn("product_id", to_int("_raw_product_id"))
          .withColumn("store_id", to_int("_raw_store_id"))
          .withColumn("quantity", to_int("_raw_quantity"))
          .withColumn("return_reason_raw", F.col("_raw_return_reason"))
          .withColumn("return_id", row_hash(*[F.col(f"_raw_{c}") for c in RET_RAW])))
    s = known_flag(s, "product_id", dlt.read("products"), "product_id", "_product_known")
    s = known_flag(s, "store_id", dlt.read("stores"), "store_id", "_store_known")
    sales = (dlt.read("transactions").groupBy("product_id", "store_id")
             .agg(F.min("transaction_date").alias("first_sale_date"), F.sum("quantity").alias("sold_qty")))
    return s.join(F.broadcast(sales), ["product_id", "store_id"], "left")


def _returns_project(d):
    known = ", ".join("'" + r + "'" for r in KNOWN_RETURN_REASONS)
    reason = F.expr(f"CASE WHEN return_reason_raw IS NOT NULL AND upper(return_reason_raw) IN ({known}) "
                    f"THEN upper(return_reason_raw) ELSE 'UNKNOWN' END").alias("return_reason")
    return d.select(*[c for c in RET_OUT if c != "return_reason"], reason, *LINEAGE)


publish("returns", returns_stage, RET_RAW,
        project=_returns_project,
        table="returns",
        comment=describe("Returned items by store and day.", "one row per return line (return_id)", "bronze returns CSV",
                         "return_reason is UPPER case; blank or unknown reasons are stored as UNKNOWN."))
