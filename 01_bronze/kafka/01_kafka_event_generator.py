# Databricks notebook source
# MAGIC %md
# MAGIC # 01_kafka_event_generator: source simulator (not ingestion, never scheduled)
# MAGIC Plays the online store: every second it publishes new `online_orders` and `store_inventory_events` messages to Confluent Kafka, using the real IDs in `master_ids.json`.
# MAGIC Planted defects follow the Data Dictionary rates. The defect label is saved only in `logging.kafka_answer_key` (test evidence), never sent to Kafka.
# MAGIC Parameters: `duration_sec`, `orders_per_sec`.

# COMMAND ----------

# MAGIC %pip install -q confluent-kafka

# COMMAND ----------

# MAGIC %run ../../00_setup/00_config

# COMMAND ----------

import json, random, time, uuid
from collections import deque
from datetime import timedelta
from confluent_kafka import Producer

dbutils.widgets.text("duration_sec", "60", "Run for (seconds)")
dbutils.widgets.text("orders_per_sec", "2", "Orders per second")
DURATION_SEC, ORDERS_PER_SEC = int(dbutils.widgets.get("duration_sec")), int(dbutils.widgets.get("orders_per_sec"))

ANSWER_KEY_TABLE = f"{CATALOG}.{LOGGING}.kafka_answer_key"
TOPIC_ORDERS, TOPIC_INVENTORY = "online_orders", "store_inventory_events"
UNKNOWN_ID = 999999   # not in the master data: referential integrity defect

master = json.loads(spark.read.option("wholetext", "true").text(f"{REFERENCE}/master_ids.json").first().value)
CUSTOMER_IDS = [int(c) for c in master["customer_ids"]]
STORE_IDS = [int(s) for s in master["stores"]]
PRODUCT_PRICE = {int(p): float(v["retail_price"]) for p, v in master["products"].items()}
PRODUCT_IDS = list(PRODUCT_PRICE)
PAYMENT_METHODS = master["payment_methods"]
INVENTORY_TYPES = master["inventory_event_types"]

rng = random.Random(int(datetime.now(timezone.utc).timestamp()))   # new seed per run: unique ids across runs
recent_orders = deque(maxlen=500)                                  # clean placed orders, for normal cancellations
PAYMENT_WEIGHTS = [{"CARD": 0.55, "PAYPAL": 0.25}.get(m, 0.10) for m in PAYMENT_METHODS]
INVENTORY_WEIGHTS = [{"RESTOCK": 0.60, "ADJUSTMENT": 0.25, "WRITE_OFF": 0.15}.get(t, 0.10) for t in INVENTORY_TYPES]

# Data Dictionary "Errors to inject" rates (2% duplicates are added separately)
ORDER_DEFECTS = [("malformed_json", .005), ("missing_id", .003), ("bad_quantity", .003), ("unknown_fk", .003),
                 ("amount_mismatch", .005), ("unknown_payment", .003), ("unknown_event_type", .002),
                 ("bad_timestamp", .002), ("orphan_cancel", .003), ("late", .01), ("out_of_order", .03)]
INVENTORY_DEFECTS = [("malformed_json", .005), ("missing_id", .003), ("unknown_fk", .003), ("zero_quantity", .005),
                     ("sign_mismatch", .003), ("late", .01)]


def new_uuid():
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def pick_defect(defects):
    r, total = rng.random(), 0.0
    for name, p in defects:
        total += p
        if r < total:
            return name


def finish(topic, key, event, defect):
    """Message dict (plus the 2% duplicate); a malformed message is a truncated JSON text."""
    value = json.dumps(event)
    if defect == "malformed_json":
        value = value[: rng.randint(10, len(value) - 5)]
    msg = {"topic": topic, "key": key, "value": value, "defect": defect or "clean"}
    return [msg, {**msg, "defect": "duplicate"}] if rng.random() < 0.02 else [msg]
