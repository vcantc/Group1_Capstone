# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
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


def order_messages(now):
    defect = pick_defect(ORDER_DEFECTS)
    if defect is None and recent_orders and rng.random() < 0.05:   # normal cancellation of an earlier order
        ev = {**rng.choice(recent_orders), "event_id": new_uuid(), "event_type": "ORDER_CANCELLED", "event_timestamp": iso(now)}
    else:
        pid, qty = rng.choice(PRODUCT_IDS), rng.randint(1, 5)
        price = PRODUCT_PRICE[pid]
        discount = round(price * qty * rng.choice([0, 0, 0, 0.05, 0.10]), 2)
        ev = {"event_id": new_uuid(), "event_type": "ORDER_PLACED", "order_id": f"ORD-{rng.getrandbits(40):010x}",
              "event_timestamp": iso(now), "customer_id": rng.choice(CUSTOMER_IDS), "store_id": rng.choice(STORE_IDS),
              "product_id": pid, "quantity": qty, "unit_price": price, "discount_amount": discount,
              "order_amount": round(price * qty - discount, 2), "payment_method": rng.choices(PAYMENT_METHODS, PAYMENT_WEIGHTS)[0]}
    if defect == "missing_id":           ev[rng.choice(["event_id", "order_id"])] = None
    elif defect == "bad_quantity":       ev["quantity"] = rng.choice([0, -1, -2])
    elif defect == "unknown_fk":         ev[rng.choice(["customer_id", "product_id", "store_id"])] = UNKNOWN_ID
    elif defect == "amount_mismatch":    ev["order_amount"] = round(ev["order_amount"] + rng.choice([5, 10, -3]), 2)
    elif defect == "unknown_payment":    ev["payment_method"] = "CRYPTO"
    elif defect == "unknown_event_type": ev["event_type"] = "ORDER_SHIPPED"
    elif defect == "bad_timestamp":      ev["event_timestamp"] = rng.choice([None, iso(now + timedelta(days=2))])
    elif defect == "orphan_cancel":      ev.update(event_type="ORDER_CANCELLED", order_id=f"ORD-NEVER-{rng.getrandbits(32):08x}")
    elif defect == "late":               ev["event_timestamp"] = iso(now - timedelta(minutes=rng.randint(20, 60)))
    elif defect == "out_of_order":       ev["event_timestamp"] = iso(now - timedelta(minutes=rng.randint(1, 5)))
    if defect is None and ev["event_type"] == "ORDER_PLACED":
        recent_orders.append(ev)
    return finish(TOPIC_ORDERS, ev.get("order_id") or "", ev, defect)


def inventory_messages(now):
    defect = pick_defect(INVENTORY_DEFECTS)
    kind = rng.choices(INVENTORY_TYPES, INVENTORY_WEIGHTS)[0]
    if kind == "RESTOCK":
        qty, reason = rng.randint(10, 100), "SUPPLIER_DELIVERY"
    elif kind == "WRITE_OFF":
        qty, reason = -rng.randint(1, 10), rng.choice(["DAMAGED", "EXPIRED"])
    else:
        qty, reason = rng.choice([-5, -4, -3, -2, -1, 1, 2, 3, 4, 5]), "STOCK_COUNT"
    ev = {"event_id": new_uuid(), "event_type": kind, "event_timestamp": iso(now), "store_id": rng.choice(STORE_IDS),
          "product_id": rng.choice(PRODUCT_IDS), "quantity_change": qty, "reason_code": reason}
    if defect == "missing_id":      ev[rng.choice(["event_id", "event_timestamp"])] = None
    elif defect == "unknown_fk":    ev[rng.choice(["store_id", "product_id"])] = UNKNOWN_ID
    elif defect == "zero_quantity": ev["quantity_change"] = 0
    elif defect == "sign_mismatch": ev.update(event_type="RESTOCK", quantity_change=-rng.randint(1, 10))
    elif defect == "late":          ev["event_timestamp"] = iso(now - timedelta(minutes=rng.randint(20, 60)))
    return finish(TOPIC_INVENTORY, str(ev["store_id"]), ev, defect)


# COMMAND ----------

producer = Producer({
    "bootstrap.servers": secret("confluent-bootstrap"), "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
    "sasl.username": secret("confluent-api-key"), "sasl.password": secret("confluent-api-secret"),
    "client.id": "maven-market-fake-api", "acks": "all", "enable.idempotence": True, "linger.ms": 50})
missing = {TOPIC_ORDERS, TOPIC_INVENTORY} - set(producer.list_topics(timeout=15).topics)
assert not missing, f"Topics not found on the Confluent cluster: {missing}"


def event_id_of(value):
    try:
        return json.loads(value).get("event_id")
    except Exception:
        return None   # malformed JSON


run_id, sent, errors = new_run_id(), [], []
end = time.time() + DURATION_SEC
try:
    while time.time() < end:
        now = datetime.now(timezone.utc)
        batch = [m for _ in range(ORDERS_PER_SEC) for m in order_messages(now)]
        if rng.random() < 0.5:
            batch += inventory_messages(now)
        for m in batch:
            producer.produce(m["topic"], key=m["key"], value=m["value"], on_delivery=lambda err, msg: err and errors.append(str(err)))
            sent.append((run_id, m["topic"], m["key"], event_id_of(m["value"]), m["defect"], m["value"], now))
        producer.poll(0)
        time.sleep(1)
finally:   # cancelling the run still saves the answer key for everything already sent
    undelivered = producer.flush(30)
    if sent:
        (spark.createDataFrame(sent, "run_id string, topic string, msg_key string, event_id string, defect string, "
                                     "value string, sent_at timestamp")
              .write.mode("append").saveAsTable(ANSWER_KEY_TABLE))
    print(f"Run {run_id}: sent {len(sent)} | delivery errors {len(errors)} | undelivered {undelivered}")