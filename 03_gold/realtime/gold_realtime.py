"""Gold real-time (pipeline gold_realtime, separate from gold_batch): fact_online_orders and the per-minute tables.

fact_online_orders and fact_inventory_events are the only streaming tables in Gold: they read Silver as a stream and join the
dimensions of gold_batch (so gold_batch must have run once first) as of each event date. The per-minute tables are materialized
views built on fact_online_orders, so a late event lands in its own minute and the totals tie out to the fact.
Run this pipeline every few minutes (or continuous mode) for the 5 minute freshness target.
Pipeline settings: root folder 03_gold, source folder realtime/, default schema gold, configuration source_catalog.
"""
import os
import sys

try:  # lets the pipeline import model.py and gold_config.py from the parent folder
    _here = os.path.dirname(os.path.abspath(__file__))
    for _p in (_here, os.path.dirname(_here)):
        if _p not in sys.path:
            sys.path.append(_p)
except NameError:
    pass

import dlt

import model as T
from gold_config import GOLD_PROPS, describe, gold_name, silver_name, spark


def dimension(name):
    """Static read of a Gold dimension, joined to the stream. name: table name in gold. Returns a DataFrame."""
    return spark().read.table(gold_name(name))


def stream(table):
    """Stream of a Silver table. table: name in silver. Returns a streaming DataFrame."""
    return spark().readStream.table(silver_name(table))


@dlt.table(name="fact_online_orders", table_properties=GOLD_PROPS,
           comment=describe("Online order events for the real-time dashboard.", "one order event line",
                            "silver.online_orders and the gold dimensions", "order_event_key = xxhash64(event_id)",
                            "Amounts as sent; is_cancelled marks a cancellation of an earlier order."))
def fact_online_orders():
    return T.fact_online_orders(stream("online_orders"), dimension("dim_product"), dimension("dim_store"),
                                dimension("dim_region"), dimension("dim_customer"))


@dlt.table(name="fact_inventory_events", table_properties=GOLD_PROPS,
           comment=describe("Store inventory movements (restock, adjustment, write-off).", "one inventory event",
                            "silver.inventory_events", "inventory_event_key = xxhash64(event_id)",
                            "quantity_change is signed: positive adds stock."))
def fact_inventory_events():
    return T.fact_inventory_events(stream("inventory_events"), dimension("dim_product"), dimension("dim_store"))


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
