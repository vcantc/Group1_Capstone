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


# ----------------------------------------------------------------------------- customer (SCD Type 2)
# versions: the SCD2 rows come from silver.customers_changes, which already holds every version (one row per
#           customer_id and last_modified). Ordering by last_modified puts a late or out-of-order change in the right
#           place, and a repeated event cannot add a version because Silver keeps one row per version.
# auto_cdc: the declarative AUTO CDC flow (keys customer_id, sequence_by last_modified, SCD Type 2). It needs a
#           streaming source, so it only works once silver.customers_changes is published as a streaming table
#           (today it is a materialized view, which cannot be read as a stream).
CDC_MODE = spark().conf.get("customer_cdc_mode", "versions")

if CDC_MODE == "auto_cdc":
    @dlt.view(name="customer_changes_feed")
    def customer_changes_feed():
        return spark().readStream.option("skipChangeCommits", "true").table(silver_name("customers_changes"))

    dlt.create_streaming_table(name="customer_history", table_properties=GOLD_PROPS,
                               comment="AUTO CDC SCD Type 2 history of customers (__START_AT, __END_AT). Engineers only.")
    auto_cdc = getattr(dlt, "create_auto_cdc_flow", None) or dlt.apply_changes
    auto_cdc(target="customer_history", source="customer_changes_feed", keys=["customer_id"],
             sequence_by=F.col("last_modified"), stored_as_scd_type=2, except_column_list=["ingestion_ts", "dq_flags"])


def customer_versions():
    if CDC_MODE == "auto_cdc":
        return T.customer_versions_from_auto_cdc(dlt.read("customer_history"))
    return T.customer_versions_from_changes(silver("customers_changes"))


@dlt.table(name="dim_customer", table_properties=GOLD_PROPS,
           comment=describe("Customer history (SCD Type 2): one row per version with its validity dates.",
                            "one row per customer_id and version", "silver.customers_changes",
                            "customer_key = xxhash64(customer_id, effective_from), business key customer_id",
                            "Facts join on customer_id and sale date >= effective_from and < effective_to. The first "
                            "version is valid from 1900-01-01. Contains PII."))
def dim_customer():
    return T.dim_customer(customer_versions())
