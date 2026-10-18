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
