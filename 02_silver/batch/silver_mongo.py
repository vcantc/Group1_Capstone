"""Silver, part 2 (same pipeline as silver_batch.py and silver_kafka.py): MongoDB datasets customers and products.

Both are SCD Type 2 tables (AUTO CDC, sequenced by last_modified): one row per document version with __START_AT / __END_AT.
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

from rules import WARN, accurate, bronze_stream, complete, consistent, describe, publish, sql_list, typed, valid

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
OPTIONAL_CUSTOMER = ("email", "phone")

publish("customers", "customers",
        lambda: typed(bronze_stream("customers", [c for c in CUSTOMERS if c not in OPTIONAL_CUSTOMER], OPTIONAL_CUSTOMER), CUSTOMERS),
        list(CUSTOMERS),
        complete("customer_id", "last_modified", "total_children", "num_children_at_home", "customer_country")
        + valid("country_known", f"customer_country IN ({sql_list(COUNTRIES)})")
        + accurate("birthdate_plausible", "birthdate BETWEEN DATE'1900-01-01' AND current_date()", WARN)
        + valid("email_format", "email RLIKE '^[^@\\\\s]+@[^@\\\\s]+\\\\.[A-Za-z]{2,}$'", WARN)
        + complete("email", "phone", action=WARN)
        + valid("member_card_known", f"member_card IN ({sql_list(MEMBER_CARDS)})", WARN)
        + consistent("opened_after_birth", "acct_open_date >= birthdate", WARN),
        scd2={"keys": ["customer_id"], "sequence": "last_modified"},
        comment=describe("Customer history (SCD2): one row per version, current row has __END_AT NULL.",
                         "one row per customer_id and version", "bronze MongoDB customers",
                         "Contains personal data (PII); see the governance script for masks and tags."))
