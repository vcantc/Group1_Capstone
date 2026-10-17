"""Silver, streaming pipeline: Kafka events (online_orders, inventory_events).

Own pipeline (continuous or triggered every few minutes) so batch Silver never waits for streaming.
Pipeline settings: catalog capstone_db_ws, default schema silver, configuration source_catalog = capstone_db_ws,
event log published to logging.silver_event_log_stream.

Per topic: bronze stream -> duplicates removed (event_id, 1 hour watermark) -> rules -> clean streaming table
in silver + quarantine streaming table in quarantine. Bronze already parsed the JSON; a message that was not valid
JSON arrives with NULL columns and _is_valid_json = false, and is quarantined with its original text.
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

from pyspark.sql import functions as F

from rules import (bronze_snapshot, bronze_stream, dedupe_events, describe, known_flag, publish_stream, silver_ref)

KAFKA_LINEAGE = ["_kafka_topic", "_kafka_partition", "_kafka_offset", "_kafka_timestamp", "_ingested_at", "_dq_flags"]


# ----------------------------------------------------------------------------- online orders
ORDER_COLS = ["event_id", "event_type", "order_id", "event_timestamp", "event_date", "customer_id", "store_id",
              "product_id", "quantity", "unit_price", "discount_amount", "order_amount", "payment_method"]


def orders_stage():
    s = dedupe_events(bronze_stream("online_orders")).withColumn("event_date", F.to_date("event_timestamp"))
    s = known_flag(s, "customer_id", silver_ref("customers_changes"), "customer_id", "_customer_known")
    s = known_flag(s, "store_id", silver_ref("stores"), "store_id", "_store_known")
    s = known_flag(s, "product_id", silver_ref("products"), "product_id", "_product_known")
    # was an ORDER_PLACED seen for this order_id? Only used by the orphan cancellation warning.
    return known_flag(s, "order_id", placed_orders(), "order_id", "_placed_seen")


def placed_orders():
    """Static snapshot of the order_ids that have an ORDER_PLACED event in Bronze."""
    return (bronze_snapshot("online_orders").where("event_type = 'ORDER_PLACED' AND order_id IS NOT NULL")
            .select("order_id").distinct())


publish_stream("online_orders", orders_stage,
               project=lambda d: d.select(*ORDER_COLS, *KAFKA_LINEAGE),
               table="online_orders",
               comment=describe("Validated online order events (placed and cancelled).",
                                "one row per event_id", "bronze Kafka topic online_orders",
                                "Duplicates removed within a 1 hour watermark; event_timestamp is event time, _kafka_timestamp is arrival time."))


# ----------------------------------------------------------------------------- inventory events
INV_COLS = ["event_id", "event_type", "event_timestamp", "event_date", "store_id", "product_id", "quantity_change",
            "reason_code"]


def inventory_stage():
    s = dedupe_events(bronze_stream("inventory_events")).withColumn("event_date", F.to_date("event_timestamp"))
    s = known_flag(s, "store_id", silver_ref("stores"), "store_id", "_store_known")
    return known_flag(s, "product_id", silver_ref("products"), "product_id", "_product_known")


publish_stream("inventory_events", inventory_stage,
               project=lambda d: d.select(*INV_COLS, *KAFKA_LINEAGE),
               table="inventory_events",
               comment=describe("Validated store inventory movements (restock, adjustment, write-off).",
                                "one row per event_id", "bronze Kafka topic store_inventory_events",
                                "quantity_change is signed: positive adds stock, negative removes stock."))
