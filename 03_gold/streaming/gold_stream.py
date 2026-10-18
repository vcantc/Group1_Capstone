"""Gold stream (pipeline gold_stream, separate from gold_batch): fact_online_orders and the per-minute tables.

Runs every few minutes, or continuous during the demo, for the 5 minute freshness target.
fact_online_orders is a streaming table: each new Silver event is joined to the current dimensions of gold_batch
(stream-static join), so gold_batch must have run once first. The per-minute tables are materialized views over it,
so a late event still lands in its own minute and the totals tie out to the fact.
Pipeline settings: root folder 03_gold, source folder streaming/, default schema gold, configuration source_catalog.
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
from common import GOLD_PROPS, describe, gold_name, silver_name, spark


def dimension(name):
    return spark().read.table(gold_name(name))


@dlt.table(name="fact_online_orders", table_properties=GOLD_PROPS,
           comment=describe("Online order events for the real-time dashboard.", "one order event line",
                            "silver.online_orders (stream), gold dimensions",
                            "order_event_key = xxhash64(event_id)",
                            "Amounts as sent; is_cancelled marks a cancellation of an earlier order."))
def fact_online_orders():
    orders = spark().readStream.option("skipChangeCommits", "true").table(silver_name("online_orders"))
    return T.fact_online_orders(orders, dimension("dim_product"), dimension("dim_store"), dimension("dim_customer"))


@dlt.table(name="agg_orders_per_minute", table_properties=GOLD_PROPS,
           comment=describe("Orders, revenue and active customers per minute.", "event_minute", "gold.fact_online_orders",
                            extra="revenue = placed order_amount minus cancelled order_amount."))
def agg_orders_per_minute():
    return T.agg_orders_per_minute(dlt.read("fact_online_orders"))


@dlt.table(name="agg_payment_mix_minute", table_properties=GOLD_PROPS,
           comment=describe("Orders and revenue by payment method per minute.", "event_minute, payment_method",
                            "gold.fact_online_orders"))
def agg_payment_mix_minute():
    return T.agg_payment_mix_minute(dlt.read("fact_online_orders"))
