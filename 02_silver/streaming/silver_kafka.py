"""Silver, part 3 (same pipeline as the batch files, but streaming tables): Kafka events online_orders and inventory_events.

Per topic: Bronze stream -> duplicates removed (event_id, 1 hour watermark) -> rules -> silver table + quarantine table.
Bronze holds the raw message text; the JSON is parsed here. A malformed message has NULL columns, _is_valid_json = false and is quarantined with its original text.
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
from pyspark.sql import functions as F

from rules import bronze_name, describe, known_flag, meta, publish, spark, sql_list

WATERMARK = "1 hour"        # how long event_ids are remembered for duplicate removal
LATE_SECONDS = 15 * 60      # reached Kafka more than 15 minutes after its event time = late
ORDER_EVENTS = ("ORDER_PLACED", "ORDER_CANCELLED")
INVENTORY_EVENTS = ("RESTOCK", "ADJUSTMENT", "WRITE_OFF")
PAYMENT_METHODS = ("CARD", "PAYPAL", "GIFT_CARD", "BANK_TRANSFER")


PAYLOADS = {
    "online_orders": "event_id STRING, event_type STRING, order_id STRING, event_timestamp TIMESTAMP, customer_id INT, "
                     "store_id INT, product_id INT, quantity INT, unit_price DECIMAL(10,2), discount_amount DECIMAL(10,2), "
                     "order_amount DECIMAL(10,2), payment_method STRING",
    "store_inventory_events": "event_id STRING, event_type STRING, event_timestamp TIMESTAMP, store_id INT, product_id INT, "
                              "quantity_change INT, reason_code STRING"}


def parsed(df, dataset):
    """Adds the payload columns and _is_valid_json to a Bronze Kafka table (batch or stream)."""
    return (df.withColumn("_p", F.from_json("_raw_payload", PAYLOADS[dataset])).select("_p.*", "*").drop("_p")
              .withColumn("_is_valid_json", F.expr("try_parse_json(_raw_payload) IS NOT NULL")))


def events(dataset):
    """Parsed Bronze Kafka stream without duplicate events, plus the columns publish() needs (_raw_record, _source).

    The watermark column is event time capped at arrival time, so one event stamped in the future cannot move the
    watermark ahead. A message without event_id gets the key NOID-partition-offset so such messages are never merged."""
    b = parsed(spark().readStream.table(bronze_name(dataset)), dataset)
    key = F.coalesce("event_id", F.concat(F.lit("NOID-"), F.col("_kafka_partition").cast("string"), F.lit("-"),
                                          F.col("_kafka_offset").cast("string")))
    capped = F.coalesce(F.least("event_timestamp", "_kafka_timestamp"), F.col("_kafka_timestamp"))
    return (b.withColumn("_dedupe_key", key).withColumn("_event_time_capped", capped)
             .withWatermark("_event_time_capped", WATERMARK).dropDuplicatesWithinWatermark(["_dedupe_key"])
             .withColumn("event_date", F.to_date("event_timestamp"))
             .withColumn("_raw_record", F.col("_raw_payload"))
             .withColumn("_source", F.concat_ws("/", "_kafka_topic", F.col("_kafka_partition").cast("string"),
                                                F.col("_kafka_offset").cast("string"))))


# rules every topic must pass
COMMON = {"json_valid": "_is_valid_json",
          "event_id_present": "event_id IS NOT NULL",
          "timestamp_valid": "event_timestamp IS NOT NULL AND event_timestamp <= current_timestamp() + INTERVAL 5 MINUTES"}
LATE = f"event_timestamp IS NULL OR unix_timestamp(_kafka_timestamp) - unix_timestamp(event_timestamp) <= {LATE_SECONDS}"

# ----------------------------------------------------------------------------- online orders
ORDERS = ["event_id", "event_type", "order_id", "event_timestamp", "event_date", "customer_id", "store_id", "product_id",
          "quantity", "unit_price", "discount_amount", "order_amount", "payment_method"]


def orders_stage():
    s = events("online_orders")
    s = known_flag(s, "customer_id", dlt.read("customers_changes"), "customer_id", "_customer_known")
    s = known_flag(s, "store_id", dlt.read("stores"), "store_id", "_store_known")
    s = known_flag(s, "product_id", dlt.read("products"), "product_id", "_product_known")
    placed = (parsed(spark().read.table(bronze_name("online_orders")), "online_orders").where("event_type = 'ORDER_PLACED' AND order_id IS NOT NULL")
              .select("order_id"))
    return known_flag(s, "order_id", placed, "order_id", "_placed_seen")


publish("online_orders", orders_stage, stream=True,
        quarantine={**{f"ord_{k}": v for k, v in COMMON.items()},
                    "ord_order_id_present": "order_id IS NOT NULL",
                    "ord_event_type_known": f"event_type IN ({sql_list(ORDER_EVENTS)})",
                    "ord_quantity_positive": "quantity > 0",
                    "ord_customer_known": "customer_id IS NOT NULL AND _customer_known",
                    "ord_store_known": "store_id IS NOT NULL AND _store_known",
                    "ord_product_known": "product_id IS NOT NULL AND _product_known",
                    "ord_payment_known": f"payment_method IN ({sql_list(PAYMENT_METHODS)})"},
        warn={"ord_amount_consistent": "order_amount IS NULL OR unit_price IS NULL OR quantity IS NULL OR "
                                       "abs(order_amount - (unit_price * quantity - coalesce(discount_amount, 0))) < 0.01",
              "ord_cancel_has_order": "event_type <> 'ORDER_CANCELLED' OR _placed_seen",
              "ord_not_late": LATE},
        select=lambda d: d.select(*ORDERS, *meta()),
        comment=describe("Validated online order events (placed and cancelled).", "one row per event_id",
                         "bronze Kafka topic online_orders",
                         "event_timestamp is event time, ingestion_ts is when Bronze loaded the message."))

# ----------------------------------------------------------------------------- inventory events
INVENTORY = ["event_id", "event_type", "event_timestamp", "event_date", "store_id", "product_id", "quantity_change", "reason_code"]


def inventory_stage():
    s = events("store_inventory_events")
    s = known_flag(s, "store_id", dlt.read("stores"), "store_id", "_store_known")
    return known_flag(s, "product_id", dlt.read("products"), "product_id", "_product_known")


publish("inventory_events", inventory_stage, stream=True,
        quarantine={**{f"inv_{k}": v for k, v in COMMON.items()},
                    "inv_event_type_known": f"event_type IN ({sql_list(INVENTORY_EVENTS)})",
                    "inv_store_known": "store_id IS NOT NULL AND _store_known",
                    "inv_product_known": "product_id IS NOT NULL AND _product_known",
                    "inv_quantity_not_zero": "quantity_change IS NOT NULL AND quantity_change <> 0",
                    "inv_sign_matches_type": "event_type = 'ADJUSTMENT' OR (event_type = 'RESTOCK' AND quantity_change > 0) "
                                             "OR (event_type = 'WRITE_OFF' AND quantity_change < 0)"},
        warn={"inv_not_late": LATE},
        select=lambda d: d.select(*INVENTORY, *meta()),
        comment=describe("Validated store inventory movements (restock, adjustment, write-off).", "one row per event_id",
                         "bronze Kafka topic store_inventory_events",
                         "quantity_change is signed: positive adds stock, negative removes stock."))
