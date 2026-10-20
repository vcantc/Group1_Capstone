"""Gold batch, part 2 (pipeline gold_batch): fact_sales and fact_returns (materialized views).

Each fact row joins the dimension version that was valid on its event date, so history is reported as it was.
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
from gold_config import GOLD_PROPS, describe, silver


@dlt.table(name="fact_sales", table_properties=GOLD_PROPS,
           comment=describe("Unified store and online sales with gross, discount, net, cost and profit.",
                            "one row per product line sold, from either a store receipt or an online order event",
                            "silver.transactions, silver.online_orders and the SCD2 dimensions",
                            "sales_key = xxhash64(channel, txn_id or event_id)",
                            "ORDER_CANCELLED lines have negative quantity and measures. Price and cost are the product "
                            "version valid on the sale date. margin is computed after aggregation, not stored per row."))
def fact_sales():
    return T.fact_sales(silver("transactions"), silver("online_orders"), dlt.read("dim_product"), dlt.read("dim_store"),
                        dlt.read("dim_region"), dlt.read("dim_customer"), dlt.read("dim_promotion"))


@dlt.table(name="fact_returns", table_properties=GOLD_PROPS,
           comment=describe("Returned items with their retail value and cost.", "one return record", "silver.returns",
                            "return_key = xxhash64(return_id)", "Returns have no customer. return_cost is FINANCIAL."))
def fact_returns():
    return T.fact_returns(silver("returns"), dlt.read("dim_product"), dlt.read("dim_store"), dlt.read("dim_region"))

