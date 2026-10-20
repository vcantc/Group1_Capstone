"""Silver, part 1 (same pipeline as silver_mongo.py and silver_kafka.py): CSV datasets as streaming tables.

calendar, regions, stores, promotions, transactions, returns. Each: typed columns, KPI rules (rules.py), silver.<name> + quarantine.<name>.
Pipeline settings: root folder 02_silver, source folders batch/, streaming/ and quality/, configuration source_catalog.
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

from rules import WARN, accurate, bronze_stream, complete, consistent, describe, publish, sql_list, typed, valid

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
