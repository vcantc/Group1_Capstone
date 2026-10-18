"""Local Spark session and a tiny hand-made Silver dataset (gold_plan.md group F) for the Gold unit tests.

3 customers (customer 1 moves from Seattle to Portland), 3 products, 2 stores in 2 regions, 1 promotion,
7 store sales lines, 3 online events (one is a cancellation) and 2 returns. Expected values are worked out by hand in
test_gold_transforms.py.
"""
import datetime as dt
import os
import sys
from decimal import Decimal as D

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "03_gold"))

import transforms as T  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    # session time zone stays the machine's, like Python's naive datetimes, so dates do not shift
    s = (SparkSession.builder.master("local[1]").appName("gold-tests")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def d(text):
    return dt.date.fromisoformat(text)


def ts(text):
    return dt.datetime.fromisoformat(text)


CUSTOMER_DDL = ("customer_id int, customer_acct_num string, first_name string, last_name string, customer_address string, "
                "customer_city string, customer_state_province string, customer_postal_code string, customer_country string, "
                "birthdate date, marital_status string, yearly_income string, gender string, total_children int, "
                "num_children_at_home int, education string, acct_open_date date, member_card string, occupation string, "
                "homeowner string, email string, phone string, last_modified timestamp")


def customer(cid, city, card, modified):
    return (cid, f"A{cid}", f"First{cid}", f"Last{cid}", f"{cid} Main St", city, "WA", "98000", "USA", d("1980-01-01"),
            "M", "$30K - $50K", "F", 1, 0, "Bachelors", d("1995-01-01"), card, "Professional", "Y",
            f"c{cid}@example.com", "555-0100", ts(modified))


@pytest.fixture(scope="session")
def silver(spark):
    """The Silver tables Gold reads, with Silver's column names and types."""
    regions = spark.createDataFrame([(1, "Seattle", "North West"), (2, "Los Angeles", "South West")],
                                    "region_id int, sales_district string, sales_region string")
    stores = spark.createDataFrame(
        [(10, 1, "Supermarket", "Store 10", "1 A St", "Seattle", "WA", "USA", "555-111-2222", d("1990-01-01"), d("1995-01-01"), 1000, 600),
         (20, 2, "Supermarket", "Store 20", "2 B St", "Los Angeles", "CA", "USA", "555-333-4444", d("1991-01-01"), d("1996-01-01"), 2000, 1000)],
        "store_id int, region_id int, store_type string, store_name string, store_street_address string, store_city string, "
        "store_state string, store_country string, store_phone string, first_opened_date date, last_remodel_date date, "
        "total_sqft int, grocery_sqft int")
    products = spark.createDataFrame(
        [(100, "Alpha", "Alpha Chips", "SKU100", D("2.00"), D("1.00"), 1.0, True, False, "Snacks", ts("2026-10-01 00:00:00")),
         (200, "Beta", "Beta Cola", "SKU200", D("5.00"), D("3.00"), 2.0, True, True, "Drinks", ts("2026-10-01 00:00:00")),
         (300, "Gamma", "Gamma Nuts", "SKU300", D("10.00"), D("4.00"), 0.5, False, False, "Snacks", ts("2026-10-01 00:00:00"))],
        "product_id int, product_brand string, product_name string, product_sku string, product_retail_price decimal(10,2), "
        "product_cost decimal(10,2), product_weight double, recyclable boolean, low_fat boolean, product_category string, "
        "last_modified timestamp")
    promotions = spark.createDataFrame(
        [(1, "Alpha 10% Off", "PERCENT_OFF", D("10.00"), d("1997-01-01"), d("1997-01-31"), "Alpha", "North West")],
        "promotion_id int, promotion_name string, promotion_type string, discount_pct decimal(5,2), start_date date, "
        "end_date date, product_brand string, sales_region string")
    calendar = spark.createDataFrame([(d("1997-01-01") + dt.timedelta(days=i),) for i in range(800)]
                                     + [(d("2026-10-01") + dt.timedelta(days=i),) for i in range(31)], "date date")
    customers = spark.createDataFrame(
        [customer(1, "Seattle", "Golden", "2026-10-01 00:00:00"),
         customer(1, "Portland", "Golden", "2026-10-08 00:00:00"),
         customer(2, "Tacoma", "Bronze", "2026-10-01 00:00:00"),
         customer(3, "Spokane", "Bronze", "2026-10-01 00:00:00")], CUSTOMER_DDL)
    transactions = spark.createDataFrame(
        [("t1", d("1997-01-05"), d("1997-01-01"), 100, 1, 10, 3, None),
         ("t2", d("1997-01-05"), d("1997-01-01"), 200, 1, 10, 1, None),
         ("t3", d("1997-01-10"), d("1997-01-01"), 100, 2, 20, 2, None),
         ("t4", d("1997-02-01"), d("1997-01-01"), 100, 2, 10, 5, None),
         ("t5", d("1997-01-31"), d("1997-01-01"), 300, 3, 10, 1, None),
         ("t6", d("1998-03-01"), d("1998-01-01"), 200, 3, 20, 2, "STORE"),
         ("t7", d("1997-01-31"), d("1997-01-01"), 100, 3, 10, 1, None)],
        "txn_id string, transaction_date date, stock_date date, product_id int, customer_id int, store_id int, "
        "quantity int, checkout_type string")
    orders = spark.createDataFrame(
        [("e1", "ORDER_PLACED", "A", ts("2026-10-17 10:00:10"), d("2026-10-17"), 1, 10, 300, 2, D("10.00"), D("1.00"), D("19.00"), "CARD"),
         ("e2", "ORDER_PLACED", "B", ts("2026-10-17 10:00:40"), d("2026-10-17"), 2, 20, 200, 1, D("5.00"), D("0.00"), D("5.00"), "PAYPAL"),
         ("e3", "ORDER_CANCELLED", "B", ts("2026-10-17 10:05:00"), d("2026-10-17"), 2, 20, 200, 1, D("5.00"), D("0.00"), D("5.00"), "PAYPAL")],
        "event_id string, event_type string, order_id string, event_timestamp timestamp, event_date date, customer_id int, "
        "store_id int, product_id int, quantity int, unit_price decimal(10,2), discount_amount decimal(10,2), "
        "order_amount decimal(10,2), payment_method string")
    returns = spark.createDataFrame(
        [("r1", d("1997-01-20"), 100, 10, 1, "DAMAGED"), ("r2", d("1998-03-05"), 200, 20, 1, "EXPIRED")],
        "return_id string, return_date date, product_id int, store_id int, quantity int, return_reason string")
    return dict(regions=regions, stores=stores, products=products, promotions=promotions, calendar=calendar,
                customers_changes=customers, transactions=transactions, online_orders=orders, returns=returns)


@pytest.fixture(scope="session")
def gold(silver):
    """The Gold tables built from the fixture, the same way the pipelines build them."""
    g = {"dim_date": T.dim_date(silver["calendar"]), "dim_region": T.dim_region(silver["regions"]),
         "dim_product": T.dim_product(silver["products"]), "dim_promotion": T.dim_promotion(silver["promotions"]),
         "dim_customer": T.dim_customer(T.customer_versions_from_changes(silver["customers_changes"]))}
    g["dim_store"] = T.dim_store(silver["stores"], g["dim_region"])
    g["fact_sales"] = T.fact_sales(silver["transactions"], silver["online_orders"], g["dim_product"], g["dim_store"],
                                   g["dim_region"], g["dim_customer"], g["dim_promotion"])
    g["fact_returns"] = T.fact_returns(silver["returns"], g["dim_product"], g["dim_store"])
    g["fact_online_orders"] = T.fact_online_orders(silver["online_orders"], g["dim_product"], g["dim_store"], g["dim_customer"])
    sliced = T.with_slices(g["fact_sales"], g["dim_date"], g["dim_product"], g["dim_region"])
    g["sales_sliced"] = sliced
    g["agg_sales_monthly_region"] = T.agg_sales_monthly(sliced, "sales_region")
    g["agg_returns_monthly"] = T.agg_returns_monthly(g["fact_returns"], sliced, g["dim_date"], g["dim_product"], g["dim_region"])
    stats = T.customer_stats(g["fact_sales"], g["dim_customer"])
    g["agg_customer_summary"] = T.agg_customer_summary(stats)
    g["agg_loyalty_mix"] = T.agg_loyalty_mix(stats)
    g["agg_orders_per_minute"] = T.agg_orders_per_minute(g["fact_online_orders"])
    g["agg_payment_mix_minute"] = T.agg_payment_mix_minute(g["fact_online_orders"])
    return {k: v.cache() for k, v in g.items()}
