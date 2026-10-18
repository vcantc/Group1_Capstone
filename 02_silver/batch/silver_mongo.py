"""Silver, part 2 (same pipeline as silver_batch.py and silver_kafka.py): MongoDB datasets customers_changes and products.

Customers stay a version feed (one row per customer_id and last_modified); Gold builds SCD2 from it.
Products keep only the current version per product_id.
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
from pyspark.sql import Window
from pyspark.sql import functions as F

from rules import base_stage, describe, keep_latest, meta, publish, sql_list, typed

COUNTRIES = ("USA", "Canada", "Mexico")
MEMBER_CARDS = ("Bronze", "Silver", "Golden", "Normal")

# email, phone and product_category are optional: older documents do not carry them, so Bronze may not have the column yet
# ----------------------------------------------------------------------------- customers
CUSTOMERS = {"customer_id": "int", "customer_acct_num": "text", "first_name": "text", "last_name": "text",
             "customer_address": "text", "customer_city": "text", "customer_state_province": "text",
             "customer_postal_code": "text", "customer_country": "text", "birthdate": "date_any", "marital_status": "text",
             "yearly_income": "text", "gender": "text", "total_children": "int", "num_children_at_home": "int",
             "education": "text", "acct_open_date": "date_any", "member_card": "text", "occupation": "text",
             "homeowner": "text", "email": "text", "phone": "text", "last_modified": "timestamp"}

publish("customers_changes",
        stage=lambda: typed(base_stage("customers", [c for c in CUSTOMERS if c not in ("email", "phone")], optional=("email", "phone")), CUSTOMERS),
        quarantine={"cust_id_valid": "customer_id IS NOT NULL",
                    "cust_last_modified_valid": "last_modified IS NOT NULL",
                    "cust_children_numeric": "total_children IS NOT NULL AND num_children_at_home IS NOT NULL",
                    "cust_country_known": f"customer_country IN ({sql_list(COUNTRIES)})"},
        warn={"cust_birthdate_plausible": "birthdate IS NULL OR (birthdate >= DATE'1900-01-01' AND birthdate <= current_date())",
              "cust_email_valid": "email IS NULL OR email RLIKE '^[^@\\\\s]+@[^@\\\\s]+\\\\.[A-Za-z]{2,}$'",
              "cust_contact_present": "email IS NOT NULL AND phone IS NOT NULL",
              "cust_member_card_valid": f"member_card IS NULL OR member_card IN ({sql_list(MEMBER_CARDS)})",
              "cust_open_after_birth": "acct_open_date IS NULL OR birthdate IS NULL OR acct_open_date >= birthdate"},
        select=lambda d: d.select(*CUSTOMERS, *meta()),
        keep=lambda d: keep_latest(d, ["customer_id", "last_modified"]),
        comment=describe("Cleaned customer versions, the input for the SCD2 customer dimension in Gold.",
                         "one row per customer_id and last_modified", "bronze MongoDB customers",
                         "Contains personal data (PII); see the governance script for masks and tags."))

# ----------------------------------------------------------------------------- products
PRODUCTS = {"product_id": "int", "product_brand": "text", "product_name": "text", "product_sku": "text",
            "product_retail_price": "decimal(10,2)", "product_cost": "decimal(10,2)", "product_weight": "double",
            "recyclable": "flag", "low_fat": "flag", "product_category": "text", "last_modified": "timestamp"}


def products_stage():
    s = typed(base_stage("products", [c for c in PRODUCTS if c != "product_category"], optional=("product_category",)), PRODUCTS)
    # lowest product_id that uses the same SKU, to flag a SKU shared by two products
    return s.withColumn("_sku_min_product_id", F.min("product_id").over(Window.partitionBy("product_sku")))


def latest_version(d):
    w = Window.partitionBy("product_id").orderBy(F.col("last_modified").desc(), F.col("_ingested_at").desc())
    return d.withColumn("_prod_rn", F.row_number().over(w)).filter("_prod_rn = 1")


publish("products", products_stage,
        quarantine={"prod_id_valid": "product_id IS NOT NULL",
                    "prod_last_modified_valid": "last_modified IS NOT NULL",
                    "prod_price_positive": "product_retail_price > 0"},
        warn={"prod_cost_not_above_price": "product_cost IS NULL OR product_retail_price IS NULL OR product_cost <= product_retail_price",
              "prod_brand_category_present": "product_brand IS NOT NULL AND product_category IS NOT NULL",
              "prod_weight_non_negative": "product_weight IS NULL OR product_weight >= 0",
              "prod_sku_unique": "product_sku IS NULL OR product_id IS NULL OR _sku_min_product_id = product_id"},
        select=lambda d: d.select(*PRODUCTS, *meta()),
        keep=latest_version,
        comment=describe("Current product master data.", "one row per product_id (latest version)", "bronze MongoDB products",
                         "recyclable and low_fat are BOOLEAN. Cost and margin columns are FINANCIAL."))
