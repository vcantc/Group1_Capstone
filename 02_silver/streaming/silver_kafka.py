"""Silver streaming pipeline `silver_streaming` (source file: this one only): Kafka events online_orders and inventory_events.

Per topic: Bronze stream -> JSON parsed -> duplicate events removed (event_id, 1 hour watermark) -> KPI rules -> silver + quarantine.
A malformed message has NULL columns, _is_valid_json = false and is quarantined with its original text.
Foreign keys are checked against silver.customers, stores and products of the batch pipeline (read by full name), so run silver_batch first.
It also publishes logging.dq_metrics_streaming (last line).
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

from pyspark.sql import functions as F

from rules import WARN, accurate, bronze_name, complete, consistent, describe, known_flag, publish, publish_metrics, spark, sql_list, valid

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
    """Parsed Bronze stream without duplicate events, plus _raw_record, _source and event_date.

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
COMMON = (valid("json_valid", "_is_valid_json") + complete("event_id", "event_timestamp")
          + accurate("timestamp_not_in_future", "event_timestamp <= current_timestamp() + INTERVAL 5 MINUTES")
          + consistent("not_late", f"unix_timestamp(_kafka_timestamp) - unix_timestamp(event_timestamp) <= {LATE_SECONDS}", WARN))

# ----------------------------------------------------------------------------- online orders
ORDERS = ["event_id", "event_type", "order_id", "event_timestamp", "event_date", "customer_id", "store_id", "product_id",
          "quantity", "unit_price", "discount_amount", "order_amount", "payment_method"]


def orders():
    # a cancellation should refer to an ORDER_PLACED event that Bronze has seen
    placed = parsed(spark().read.table(bronze_name("online_orders")), "online_orders").where("event_type = 'ORDER_PLACED'").select("order_id")
    return known_flag(events("online_orders"), "order_id", placed, "order_id", "_placed_seen")


publish("online_orders", "online_orders", orders, ORDERS,
        COMMON + complete("order_id", "event_type", "quantity", "payment_method")
        + valid("event_type_known", f"event_type IN ({sql_list(ORDER_EVENTS)})")
        + accurate("quantity_positive", "quantity > 0")
        + valid("payment_method_known", f"payment_method IN ({sql_list(PAYMENT_METHODS)})")
        + consistent("amount_matches_lines", "abs(order_amount - (unit_price * quantity - coalesce(discount_amount, 0))) < 0.01", WARN)
        + consistent("cancellation_has_order", "event_type <> 'ORDER_CANCELLED' OR _placed_seen", WARN),
        refs={"customer_id": ("customers", "customer_id"), "store_id": ("stores", "store_id"),
              "product_id": ("products", "product_id")},
        comment=describe("Validated online order events (placed and cancelled).", "one row per event_id",
                         "bronze Kafka topic online_orders",
                         "event_timestamp is event time, ingestion_ts is when Bronze loaded the message."))

# ----------------------------------------------------------------------------- inventory events
INVENTORY = ["event_id", "event_type", "event_timestamp", "event_date", "store_id", "product_id", "quantity_change", "reason_code"]
publish("inventory_events", "store_inventory_events", lambda: events("store_inventory_events"), INVENTORY,
        COMMON + complete("event_type", "quantity_change")
        + valid("event_type_known", f"event_type IN ({sql_list(INVENTORY_EVENTS)})")
        + accurate("quantity_not_zero", "quantity_change <> 0")
        + consistent("sign_matches_type", "event_type = 'ADJUSTMENT' OR (event_type = 'RESTOCK' AND quantity_change > 0) "
                                          "OR (event_type = 'WRITE_OFF' AND quantity_change < 0)"),
        refs={"store_id": ("stores", "store_id"), "product_id": ("products", "product_id")},
        comment=describe("Validated store inventory movements (restock, adjustment, write-off).", "one row per event_id",
                         "bronze Kafka topic store_inventory_events",
                         "quantity_change is signed: positive adds stock, negative removes stock."))

publish_metrics("streaming")   # logging.dq_metrics_streaming: rule counts of this pipeline's tables