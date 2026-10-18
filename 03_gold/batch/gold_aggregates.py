"""Gold batch, part 3 (pipeline gold_batch): business tables for the dashboards and metric_definitions.

Every agg_* table is a materialized view over the Gold facts, so its totals tie out to fact_sales / fact_returns.
Ratios are fractions (0.25 = 25%). The per-minute tables are in streaming/gold_stream.py.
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

import transforms as T
from common import GOLD_PROPS, describe, spark


@dlt.view(name="sales_sliced", comment="fact_sales with year, month, category and region; not published.")
def sales_sliced():
    return T.with_slices(dlt.read("fact_sales"), dlt.read("dim_date"), dlt.read("dim_product"), dlt.read("dim_region"))


# ----------------------------------------------------------------------------- sales
@dlt.table(name="agg_sales_monthly_region", table_properties=GOLD_PROPS,
           comment=describe("Revenue, profit, margin and growth by region.", "year_month, sales_region, sales_channel",
                            "gold.fact_sales", extra="Growth compares with the previous month of the same region and channel."))
def agg_sales_monthly_region():
    return T.agg_sales_monthly(dlt.read("sales_sliced"), "sales_region")


@dlt.table(name="agg_sales_monthly_category", table_properties=GOLD_PROPS,
           comment=describe("Profit by product category.", "year_month, product_category, sales_channel", "gold.fact_sales"))
def agg_sales_monthly_category():
    return T.agg_sales_monthly(dlt.read("sales_sliced"), "product_category")


@dlt.table(name="agg_sales_daily_store", table_properties=GOLD_PROPS,
           comment=describe("Daily store performance.", "date_key, store_key", "gold.fact_sales",
                            extra="sales_region is carried for the regional row filter."))
def agg_sales_daily_store():
    return T.agg_sales_daily_store(dlt.read("sales_sliced"))


@dlt.table(name="agg_product_sales", table_properties=GOLD_PROPS,
           comment=describe("Top products per year.", "product_key, year", "gold.fact_sales",
                            extra="rank_in_year 1 = highest net sales."))
def agg_product_sales():
    return T.agg_ranked(dlt.read("sales_sliced"), "product_key")


@dlt.table(name="agg_store_sales", table_properties=GOLD_PROPS,
           comment=describe("Top stores per year.", "store_key, year", "gold.fact_sales",
                            extra="rank_in_year 1 = highest net sales. sales_region is carried for the regional row filter."))
def agg_store_sales():
    return T.agg_ranked(dlt.read("sales_sliced"), "store_key", extra=("sales_region",))


# ----------------------------------------------------------------------------- returns
@dlt.table(name="agg_returns_monthly", table_properties=GOLD_PROPS,
           comment=describe("Return rate and return value against sales.", "year_month, sales_region, product_category",
                            "gold.fact_returns, gold.fact_sales",
                            extra="return_rate_pct = return_qty / sold_qty; return_value_pct = return_value / net_sales."))
def agg_returns_monthly():
    return T.agg_returns_monthly(dlt.read("fact_returns"), dlt.read("sales_sliced"), dlt.read("dim_date"),
                                 dlt.read("dim_product"), dlt.read("dim_region"))


@dlt.table(name="agg_returns_by_reason", table_properties=GOLD_PROPS,
           comment=describe("Returns by reason and category.", "year_month, return_reason, product_category", "gold.fact_returns"))
def agg_returns_by_reason():
    return T.agg_returns_by_reason(dlt.read("fact_returns"), dlt.read("dim_date"), dlt.read("dim_product"), dlt.read("dim_region"))


# ----------------------------------------------------------------------------- customers
@dlt.view(name="customer_stats", comment="Lifetime sales and baskets per current customer; not published.")
def customer_stats():
    return T.customer_stats(dlt.read("fact_sales"), dlt.read("dim_customer"))


@dlt.table(name="agg_customer_summary", table_properties=GOLD_PROPS,
           comment=describe("Purchase behaviour per customer.", "one row per customer_id (current version)",
                            "gold.fact_sales, gold.dim_customer",
                            extra="Baskets: (customer, day) for store sales, order_id online. Unknown customers are not attributed."))
def agg_customer_summary():
    return T.agg_customer_summary(dlt.read("customer_stats"))


@dlt.table(name="agg_loyalty_mix", table_properties=GOLD_PROPS,
           comment=describe("Customers and sales by loyalty card.", "member_card", "gold.fact_sales, gold.dim_customer"))
def agg_loyalty_mix():
    return T.agg_loyalty_mix(dlt.read("customer_stats"))


# ----------------------------------------------------------------------------- metric definitions
@dlt.table(name="metric_definitions", table_properties=GOLD_PROPS,
           comment=describe("The one business definition of every KPI; dashboards and tests use these.", "one row per metric",
                            "transforms.METRICS"))
def metric_definitions():
    return T.metric_definitions(spark())
