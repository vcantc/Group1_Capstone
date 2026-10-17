"""Silver, batch pipeline, part 2: MongoDB datasets (customers_changes, products).

Customers are kept as a version feed (one row per customer_id and last_modified); Gold builds SCD2 from it.
Products keep only the current version per product_id.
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
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from rules import (base_stage, catalogue_rows, describe, keep_one_per_key, publish, spark_session, to_date_any,
                   to_decimal, to_double, to_int, to_ts)

LINEAGE = ["_source_file", "_ingested_at", "_dq_flags"]


def to_flag(c):
    """Mongo stores 1/0 (sometimes 1.0 or true/false) for yes/no fields; anything else becomes NULL."""
    return F.expr(f"CASE WHEN lower({c}) = 'true' OR try_cast({c} AS DOUBLE) = 1 THEN TRUE "
                  f"WHEN lower({c}) = 'false' OR try_cast({c} AS DOUBLE) = 0 THEN FALSE END")


# ----------------------------------------------------------------------------- customers
CUST_RAW = ["customer_id", "customer_acct_num", "first_name", "last_name", "customer_address", "customer_city",
            "customer_state_province", "customer_postal_code", "customer_country", "birthdate", "marital_status",
            "yearly_income", "gender", "total_children", "num_children_at_home", "education", "acct_open_date",
            "member_card", "occupation", "homeowner", "email", "phone", "last_modified"]
CUST_TEXT = ["customer_acct_num", "first_name", "last_name", "customer_address", "customer_city",
             "customer_state_province", "customer_postal_code", "customer_country", "marital_status", "yearly_income",
             "gender", "education", "member_card", "occupation", "homeowner", "email", "phone"]
CUST_OUT = ["customer_id", "customer_acct_num", "first_name", "last_name", "customer_address", "customer_city",
            "customer_state_province", "customer_postal_code", "customer_country", "birthdate", "marital_status",
            "yearly_income", "gender", "total_children", "num_children_at_home", "education", "acct_open_date",
            "member_card", "occupation", "homeowner", "email", "phone", "last_modified"]


def customers_stage():
    s = base_stage("customers", CUST_RAW)
    s = (s.withColumn("customer_id", to_int("_raw_customer_id"))
          .withColumn("birthdate", to_date_any("_raw_birthdate"))
          .withColumn("acct_open_date", to_date_any("_raw_acct_open_date"))
          .withColumn("total_children", to_int("_raw_total_children"))
          .withColumn("num_children_at_home", to_int("_raw_num_children_at_home"))
          .withColumn("last_modified", to_ts("_raw_last_modified")))
    for c in CUST_TEXT:
        s = s.withColumn(c, F.col(f"_raw_{c}"))
    return s


publish("customers_changes", lambda: customers_stage(), CUST_RAW,
        project=lambda d: d.select(*CUST_OUT, *LINEAGE),
        keep=lambda d: keep_one_per_key(d, ["customer_id", "last_modified"]),
        table="customers_changes",
        comment=describe("Cleaned customer versions, the input for the SCD2 customer dimension in Gold.",
                         "one row per customer_id and last_modified", "bronze MongoDB customers",
                         "Contains personal data (PII); see the governance script for masks and tags."))


# ----------------------------------------------------------------------------- products
PROD_RAW = ["product_id", "product_brand", "product_name", "product_sku", "product_retail_price", "product_cost",
            "product_weight", "recyclable", "low_fat", "product_category", "last_modified"]
PROD_OUT = ["product_id", "product_brand", "product_name", "product_sku", "product_retail_price", "product_cost",
            "product_weight", "recyclable", "low_fat", "product_category", "last_modified"]


def products_stage():
    s = base_stage("products", PROD_RAW)
    s = (s.withColumn("product_id", to_int("_raw_product_id"))
          .withColumn("product_brand", F.col("_raw_product_brand"))
          .withColumn("product_name", F.col("_raw_product_name"))
          .withColumn("product_sku", F.col("_raw_product_sku"))
          .withColumn("product_retail_price", to_decimal("_raw_product_retail_price", 10, 2))
          .withColumn("product_cost", to_decimal("_raw_product_cost", 10, 2))
          .withColumn("product_weight", to_double("_raw_product_weight"))
          .withColumn("recyclable", to_flag("_raw_recyclable"))
          .withColumn("low_fat", to_flag("_raw_low_fat"))
          .withColumn("product_category", F.col("_raw_product_category"))
          .withColumn("last_modified", to_ts("_raw_last_modified")))
    # lowest product_id that uses the same SKU, to flag a SKU shared by two products
    return s.withColumn("_sku_min_product_id", F.min("product_id").over(Window.partitionBy("product_sku")))


def _latest_per_product(d):
    w = Window.partitionBy("product_id").orderBy(F.col("last_modified").desc(), F.col("_ingested_at").desc())
    return d.withColumn("_prod_rn", F.row_number().over(w)).filter("_prod_rn = 1")


publish("products", products_stage, PROD_RAW,
        project=lambda d: d.select(*PROD_OUT, *LINEAGE),
        keep=_latest_per_product,
        table="products",
        comment=describe("Current product master data.", "one row per product_id (latest version)",
                         "bronze MongoDB products", "recyclable and low_fat are BOOLEAN. Cost and margin columns are FINANCIAL."))


# ----------------------------------------------------------------------------- rule catalogue
@dlt.table(name="logging.rule_catalogue",
           comment="Every data quality rule applied in Silver: dataset, rule, dimension, action, defect code, description.")
def rule_catalogue():
    schema = StructType([StructField(n, StringType()) for n in ("dataset", "rule_name", "dimension", "action", "defect_code", "description")])
    return spark_session().createDataFrame(catalogue_rows(), schema)
