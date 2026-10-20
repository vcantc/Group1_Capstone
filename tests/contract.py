"""Checks every Silver output against the contract Gold is built on (names, order, types) and writes it to disk.

Writing to parquet matters: it rejects duplicate column names and forces the whole plan to run, which the
earlier version of the test did not do (that is how a duplicated marital_status column slipped through).
"""
import tempfile

CONTRACT = {
    "transactions": "txn_id string, transaction_date date, stock_date date, product_id int, customer_id int, store_id int, quantity int, checkout_type string, source_file string",
    "returns": "return_id string, return_date date, product_id int, store_id int, quantity int, return_reason string, source_file string",
    "calendar": "date date",
    "stores": "store_id int, region_id int, store_type string, store_name string, store_street_address string, store_city string, store_state string, store_country string, store_phone string, first_opened_date date, last_remodel_date date, total_sqft int, grocery_sqft int",
    "regions": "region_id int, sales_district string, sales_region string",
    "promotions": "promotion_id int, promotion_name string, promotion_type string, discount_pct decimal(5,2), start_date date, end_date date, product_brand string, sales_region string",
    "customers": "customer_id int, customer_acct_num string, first_name string, last_name string, customer_address string, customer_city string, customer_state_province string, customer_postal_code string, customer_country string, birthdate date, marital_status string, yearly_income string, gender string, total_children int, num_children_at_home int, education string, acct_open_date date, member_card string, occupation string, homeowner string, email string, phone string, last_modified timestamp",
    "products": "product_id int, product_brand string, product_name string, product_sku string, product_retail_price decimal(10,2), product_cost decimal(10,2), product_weight double, recyclable boolean, low_fat boolean, product_category string, last_modified timestamp",
    "online_orders": "event_id string, event_type string, order_id string, event_timestamp timestamp, event_date date, customer_id int, store_id int, product_id int, quantity int, unit_price decimal(10,2), discount_amount decimal(10,2), order_amount decimal(10,2), payment_method string",
    "inventory_events": "event_id string, event_type string, event_timestamp timestamp, event_date date, store_id int, product_id int, quantity_change int, reason_code string",
}
SCD2 = {"regions", "stores", "promotions", "customers", "products"}   # AUTO CDC tables end with __START_AT, __END_AT
EXTRA_OK = {"ingestion_ts", "dq_flags", "__START_AT", "__END_AT"}
QUARANTINE = "dataset string, reasons array<string>, raw_record string, source_file string, ingestion_ts timestamp"


def check(outputs, expect, spark):
    from pyspark.sql.types import _parse_datatype_string
    tmp = tempfile.mkdtemp()
    for name, df in outputs.items():
        cols = df.columns
        dup = {c for c in cols if cols.count(c) > 1}
        expect(not dup, f"{name}: duplicate column names {sorted(dup)}")
        if name.startswith("quarantine."):
            want = _parse_datatype_string(QUARANTINE)
            got = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
            expect(got == [(f.name, f.dataType.simpleString()) for f in want.fields], f"{name}: quarantine layout differs: {got}")
        elif name in CONTRACT:
            want = [(f.name, f.dataType.simpleString()) for f in _parse_datatype_string(CONTRACT[name]).fields]
            got = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
            business = [g for g in got if g[0] not in EXTRA_OK]
            expect(business == want, f"{name}: columns differ from the contract.\n     want {want}\n     got  {business}")
            extra = {g[0] for g in got} - {w[0] for w in want} - EXTRA_OK
            expect(not extra, f"{name}: unexpected extra columns {sorted(extra)}")
            names = [g[0] for g in got]
            tail = [c for c in names if c not in ("__START_AT", "__END_AT")][-2:]
            expect(tail == ["ingestion_ts", "dq_flags"], f"{name}: metadata columns should end with ingestion_ts, dq_flags, got {tail}")
            expect(("__START_AT" in names and "__END_AT" in names) == (name in SCD2), f"{name}: SCD2 columns present={'__START_AT' in names}")
            leaked = [c for c in cols if c.startswith("_") and c not in ("__START_AT", "__END_AT")]
            expect(not leaked, f"{name}: leaked helper columns {leaked}")
        try:
            df.write.mode("overwrite").parquet(f"{tmp}/{name}")
        except Exception as e:  # noqa: BLE001
            expect(False, f"{name}: cannot be written: {str(e)[:200]}")
    print(f"contract check: {len(outputs)} output tables checked and written")
