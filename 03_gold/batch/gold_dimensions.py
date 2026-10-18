"""Gold batch, part 1 (pipeline gold_batch, with gold_facts.py and gold_aggregates.py): the dimensions.

Every dimension is a materialized view over Silver with a surrogate key (xxhash64 of the business key) and one
UNKNOWN row with key -1. dim_customer is SCD Type 2.
Pipeline settings: root folder 03_gold, source folder batch/, default schema gold, configuration source_catalog.
Optional configuration customer_cdc_mode: versions (default) or auto_cdc (see dim_customer below).
"""
import os
import sys

try:  # lets the pipeline import transforms.py and common.py from the parent folder
    _here = os.path.dirname(os.path.abspath(__file__))
    for _p in (_here, os.path.dirname(_here)):
        if _p not in sys.path:
            sys.path.append(_p)
except NameError:
    pass

import dlt
from pyspark.sql import functions as F

import transforms as T
from common import GOLD_PROPS, describe, silver, silver_name, spark

# ----------------------------------------------------------------------------- simple dimensions


@dlt.table(name="dim_date", table_properties=GOLD_PROPS,
           comment=describe("Calendar attributes for every day from 1997 to 2026.", "one row per date",
                            "silver.calendar", "date_key INT yyyymmdd (-1 = UNKNOWN)"))
def dim_date():
    return T.dim_date(silver("calendar"))


@dlt.table(name="dim_region", table_properties=GOLD_PROPS,
           comment=describe("Sales districts and regions; the row filter works on sales_region.", "one row per region_id",
                            "silver.regions", "region_key = xxhash64(region_id), business key region_id"))
def dim_region():
    return T.dim_region(silver("regions"))


@dlt.table(name="dim_store", table_properties=GOLD_PROPS,
           comment=describe("Store master data with its region and the grocery share of the floor area.",
                            "one row per store_id", "silver.stores, dim_region",
                            "store_key = xxhash64(store_id), business key store_id"))
def dim_store():
    return T.dim_store(silver("stores"), dlt.read("dim_region"))


@dlt.table(name="dim_product", table_properties=GOLD_PROPS,
           comment=describe("Current product attributes, price and cost (SCD Type 1).", "one row per product_id",
                            "silver.products", "product_key = xxhash64(product_id), business key product_id",
                            "unit_cost is FINANCIAL. Price history is not kept."))
def dim_product():
    return T.dim_product(silver("products"))


@dlt.table(name="dim_promotion", table_properties=GOLD_PROPS,
           comment=describe("Percent-off promotions by brand, date range and region.", "one row per promotion_id",
                            "silver.promotions", "promotion_key = xxhash64(promotion_id), business key promotion_id",
                            "sales_region NULL means all regions."))
def dim_promotion():
    return T.dim_promotion(silver("promotions"))
