"""Gold batch, part 2 (pipeline gold_batch): fact_sales, fact_returns and fact_inventory_events.

Facts are materialized views: Silver dimensions can change (latest versions, late customer changes), so a full
recompute keeps every key and promotion match correct. Measures are signed by quantity (see transforms.py).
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
from common import GOLD_PROPS, describe, silver


@dlt.table(name="fact_sales", table_properties=GOLD_PROPS,
           comment=describe("Unified store and online sales with gross, discount, net, cost and profit.",
                            "one row per product line sold, from either a store receipt or an online order event",
                            "silver.transactions, silver.online_orders, silver.promotions (via dim_promotion)",
                            "sales_key = xxhash64(channel, txn_id or event_id)",
                            "ORDER_CANCELLED lines have negative quantity and measures. Store prices are current "
                            "product prices. margin is computed after aggregation, not stored per row."))
def fact_sales():
    return T.fact_sales(silver("transactions"), silver("online_orders"), dlt.read("dim_product"), dlt.read("dim_store"),
                        dlt.read("dim_region"), dlt.read("dim_customer"), dlt.read("dim_promotion"))


@dlt.table(name="fact_returns", table_properties=GOLD_PROPS,
           comment=describe("Returned items with their retail value and cost.", "one return record",
                            "silver.returns", "return_key = xxhash64(return_id)",
                            "Returns have no customer. return_cost is FINANCIAL."))
def fact_returns():
    return T.fact_returns(silver("returns"), dlt.read("dim_product"), dlt.read("dim_store"))


@dlt.table(name="fact_inventory_events", table_properties=GOLD_PROPS,
           comment=describe("Store inventory movements (restock, adjustment, write-off).", "one inventory event",
                            "silver.inventory_events", "inventory_event_key = xxhash64(event_id)",
                            "quantity_change is signed: positive adds stock."))
def fact_inventory_events():
    return T.fact_inventory_events(silver("inventory_events"), dlt.read("dim_product"), dlt.read("dim_store"))
