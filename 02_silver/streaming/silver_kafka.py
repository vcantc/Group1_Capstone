# Databricks notebook source
# MAGIC %md
# MAGIC # Silver streaming: Kafka events
# MAGIC Tables: online_orders, inventory_events.
# MAGIC
# MAGIC Pipeline `silver_streaming`. This notebook is its only source file. Pipeline setting: `source_catalog` (the catalog that holds the Bronze and Silver tables).
# MAGIC
# MAGIC **Run `silver_batch` first.** The foreign-key checks read `silver.customers`, `silver.stores` and `silver.products`, which are built by that pipeline.
# MAGIC
# MAGIC Every table below is built in the same four steps:
# MAGIC
# MAGIC | Step | Object | What it does |
# MAGIC |---|---|---|
# MAGIC | 1 | `<table>_typed` (view) | Reads Bronze, unpacks the JSON, removes duplicate events, checks the foreign keys and lists the rules each row breaks |
# MAGIC | 2 | `<table>_checked` (temporary table) | Built-in expectations: **drop** rows that break a quarantine rule, **count** rows that break a warn rule |
# MAGIC | 3 | `<table>` (Silver table) | The rows that passed |
# MAGIC | 4 | `quarantine.<table>` | The rows that were dropped, with the broken rules and the original message |
# MAGIC
# MAGIC **Quarantine rule:** the row leaves Silver and is kept in `quarantine.<table>`.
# MAGIC **Warn rule:** the row stays in Silver and the rule name is written to `dq_flags`.
# MAGIC
# MAGIC A rule counts as broken only when its condition is false. A missing value is not judged by the other rules, because the completeness rules already catch it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC `BRONZE` and `SILVER` are the schemas that hold the Bronze and Silver tables. The pipeline setting `source_catalog` tells us which catalog they are in.
# MAGIC
# MAGIC `ORDERS_SCHEMA` and `INVENTORY_SCHEMA` describe the JSON message of each topic.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

BRONZE = spark.conf.get("source_catalog") + ".bronze"
SILVER = spark.conf.get("source_catalog") + ".silver"

ORDERS_SCHEMA = (
    "event_id STRING, event_type STRING, order_id STRING, event_timestamp TIMESTAMP, "
    "customer_id INT, store_id INT, product_id INT, quantity INT, "
    "unit_price DECIMAL(10,2), discount_amount DECIMAL(10,2), order_amount DECIMAL(10,2), "
    "payment_method STRING"
)

INVENTORY_SCHEMA = (
    "event_id STRING, event_type STRING, event_timestamp TIMESTAMP, "
    "store_id INT, product_id INT, quantity_change INT, reason_code STRING"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## online_orders
# MAGIC Validated online order events (placed and cancelled). Source: `bronze_online_orders` (Kafka topic `online_orders`). One row per `event_id`.
# MAGIC
# MAGIC `event_timestamp` is when the order event happened. `ingestion_ts` is when Bronze loaded the message.
# MAGIC
# MAGIC **Quarantine rules:** the message is valid JSON, `event_id`, `event_timestamp`, `order_id`, `event_type`, `quantity` and `payment_method` are present, the timestamp is not more than 5 minutes in the future, the event type is ORDER_PLACED or ORDER_CANCELLED, the quantity is above 0, the payment method is known, and the customer, store and product exist in Silver.
# MAGIC
# MAGIC **Warn rules:** the event reached Kafka within 15 minutes of when it happened, the order amount matches unit price times quantity minus discount, and a cancellation refers to an order that Bronze has seen placed.

# COMMAND ----------

online_orders_quarantine = {
    "completeness_event_id": "event_id IS NOT NULL",
    "completeness_event_timestamp": "event_timestamp IS NOT NULL",
    "validity_json_valid": "_is_valid_json",
    "accuracy_timestamp_not_in_future": "event_timestamp IS NULL OR event_timestamp <= current_timestamp() + INTERVAL 5 MINUTES",
    "completeness_order_id": "order_id IS NOT NULL",
    "completeness_event_type": "event_type IS NOT NULL",
    "completeness_quantity": "quantity IS NOT NULL",
    "completeness_payment_method": "payment_method IS NOT NULL",
    "validity_event_type_known": "event_type IS NULL OR event_type IN ('ORDER_PLACED', 'ORDER_CANCELLED')",
    "accuracy_quantity_positive": "quantity IS NULL OR quantity > 0",
    "validity_payment_method_known": "payment_method IS NULL OR payment_method IN ('CARD', 'PAYPAL', 'GIFT_CARD', 'BANK_TRANSFER')",
    "referential_integrity_customer_id": "customer_id IS NULL OR coalesce(_in_customers, false)",
    "referential_integrity_store_id": "store_id IS NULL OR coalesce(_in_stores, false)",
    "referential_integrity_product_id": "product_id IS NULL OR coalesce(_in_products, false)",
}

online_orders_warn = {
    "consistency_not_late": "event_timestamp IS NULL OR unix_timestamp(_kafka_timestamp) - unix_timestamp(event_timestamp) <= 900",
    "consistency_amount_matches_lines": (
        "order_amount IS NULL OR unit_price IS NULL OR quantity IS NULL OR "
        "abs(order_amount - (unit_price * quantity - coalesce(discount_amount, 0))) < 0.01"
    ),
    "consistency_cancellation_has_order": "event_type IS NULL OR event_type <> 'ORDER_CANCELLED' OR coalesce(_placed_seen, false)",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### online_orders: step 1, parse the events and list the broken rules
# MAGIC Read `bronze_online_orders` as a stream and unpack the JSON message into columns (a message that is not valid JSON gets empty columns). Remove duplicate events: an `event_id` is remembered for 1 hour, and a message without an `event_id` gets the key `NOID-<partition>-<offset>` so it is never merged with another. Then check which customers, stores and products exist in Silver, and which cancelled orders were placed. Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="online_orders_typed")
def online_orders_typed():
    """Online order events from Bronze: parsed, de-duplicated, with the foreign-key checks and the broken rules of each row."""
    placed_orders = (
        spark.read.table(f"{BRONZE}.bronze_online_orders")
        .withColumn("p", F.from_json("_raw_payload", ORDERS_SCHEMA))
        .where("p.event_type = 'ORDER_PLACED'")
        .select(F.col("p.order_id").alias("placed_order_id"))
        .distinct()
        .withColumn("_placed_seen", F.lit(True))
    )
    in_customers = (
        spark.read.table(f"{SILVER}.customers")
        .select(F.col("customer_id").alias("c_id"))
        .distinct()
        .withColumn("_in_customers", F.lit(True))
    )
    in_stores = (
        spark.read.table(f"{SILVER}.stores")
        .select(F.col("store_id").alias("s_id"))
        .distinct()
        .withColumn("_in_stores", F.lit(True))
    )
    in_products = (
        spark.read.table(f"{SILVER}.products")
        .select(F.col("product_id").alias("p_id"))
        .distinct()
        .withColumn("_in_products", F.lit(True))
    )
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_online_orders")
        .withColumn("p", F.from_json("_raw_payload", ORDERS_SCHEMA))
        .select(
            "p.*",
            "_raw_payload",
            "_kafka_topic",
            "_kafka_partition",
            "_kafka_offset",
            "_kafka_timestamp",
            "_ingested_at",
        )
        .withColumn(
            "dedupe_key",
            F.coalesce(
                "event_id",
                F.concat(
                    F.lit("NOID-"),
                    F.col("_kafka_partition").cast("string"),
                    F.lit("-"),
                    F.col("_kafka_offset").cast("string"),
                ),
            ),
        )
        .withColumn("event_time_capped", F.least("event_timestamp", "_kafka_timestamp"))
        .withWatermark("event_time_capped", "1 hour")
        .dropDuplicatesWithinWatermark(["dedupe_key"])
        .selectExpr(
            "event_id",
            "event_type",
            "order_id",
            "event_timestamp",
            "to_date(event_timestamp) AS event_date",
            "customer_id",
            "store_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_amount",
            "order_amount",
            "payment_method",
            "try_parse_json(_raw_payload) IS NOT NULL AS _is_valid_json",
            "_kafka_timestamp",
            "_raw_payload AS raw_record",
            "concat_ws('/', _kafka_topic, cast(_kafka_partition AS string), cast(_kafka_offset AS string)) AS source_file",
            "_ingested_at AS ingestion_ts",
        )
        .join(placed_orders, F.col("order_id") == F.col("placed_order_id"), "left")
        .drop("placed_order_id")
        .join(in_customers, F.col("customer_id") == F.col("c_id"), "left")
        .drop("c_id")
        .join(in_stores, F.col("store_id") == F.col("s_id"), "left")
        .drop("s_id")
        .join(in_products, F.col("product_id") == F.col("p_id"), "left")
        .drop("p_id")
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in online_orders_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in online_orders_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### online_orders: steps 2 to 4
# MAGIC **Step 2, `online_orders_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `online_orders`:** the Silver table. The rows that passed, without the helper columns.
# MAGIC
# MAGIC **Step 4, `quarantine.online_orders`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="online_orders_checked", temporary=True)
@dlt.expect_all_or_drop(online_orders_quarantine)
@dlt.expect_all(online_orders_warn)
def online_orders_checked():
    """Rows that passed the online_orders quarantine rules; warn rules are only counted."""
    return dlt.read_stream("online_orders_typed")


@dlt.table(
    name="online_orders",
    comment=(
        "Purpose: validated online order events (placed and cancelled). "
        "Grain: one row per event_id. "
        "Source: bronze Kafka topic online_orders. "
        "Owner: Silver team. "
        "Quality: rules in silver_kafka.py. "
        "event_timestamp is event time, ingestion_ts is when Bronze loaded the message."
    ),
    table_properties={"quality": "silver"},
)
def silver_online_orders():
    """The online_orders rows that passed, without the helper columns."""
    return (
        dlt.read_stream("online_orders_checked")
        .drop(
            "reasons", "raw_record", "source_file", "_is_valid_json",
            "_kafka_timestamp", "_in_customers", "_in_stores", "_in_products",
            "_placed_seen",
        )
    )


@dlt.table(
    name="quarantine.online_orders",
    comment="Rows rejected from silver.online_orders with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_online_orders():
    """The online_orders rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("online_orders_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("online_orders").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## inventory_events
# MAGIC Validated store inventory movements (restock, adjustment, write-off). Source: `bronze_store_inventory_events` (Kafka topic `store_inventory_events`). One row per `event_id`.
# MAGIC
# MAGIC `quantity_change` is signed: positive adds stock, negative removes stock.
# MAGIC
# MAGIC **Quarantine rules:** the message is valid JSON, `event_id`, `event_timestamp`, `event_type` and `quantity_change` are present, the timestamp is not more than 5 minutes in the future, the event type is RESTOCK, ADJUSTMENT or WRITE_OFF, the change is not 0, a restock is positive and a write-off is negative, and the store and product exist in Silver.
# MAGIC
# MAGIC **Warn rule:** the event reached Kafka within 15 minutes of when it happened.

# COMMAND ----------

inventory_events_quarantine = {
    "completeness_event_id": "event_id IS NOT NULL",
    "completeness_event_timestamp": "event_timestamp IS NOT NULL",
    "validity_json_valid": "_is_valid_json",
    "accuracy_timestamp_not_in_future": "event_timestamp IS NULL OR event_timestamp <= current_timestamp() + INTERVAL 5 MINUTES",
    "completeness_event_type": "event_type IS NOT NULL",
    "completeness_quantity_change": "quantity_change IS NOT NULL",
    "validity_event_type_known": "event_type IS NULL OR event_type IN ('RESTOCK', 'ADJUSTMENT', 'WRITE_OFF')",
    "accuracy_quantity_not_zero": "quantity_change IS NULL OR quantity_change <> 0",
    "consistency_sign_matches_type": (
        "event_type IS NULL OR quantity_change IS NULL OR event_type = 'ADJUSTMENT' "
        "OR (event_type = 'RESTOCK' AND quantity_change > 0) "
        "OR (event_type = 'WRITE_OFF' AND quantity_change < 0)"
    ),
    "referential_integrity_store_id": "store_id IS NULL OR coalesce(_in_stores, false)",
    "referential_integrity_product_id": "product_id IS NULL OR coalesce(_in_products, false)",
}

inventory_events_warn = {
    "consistency_not_late": "event_timestamp IS NULL OR unix_timestamp(_kafka_timestamp) - unix_timestamp(event_timestamp) <= 900",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### inventory_events: step 1, parse the events and list the broken rules
# MAGIC Read `bronze_store_inventory_events` as a stream and unpack the JSON message into columns (a message that is not valid JSON gets empty columns). Remove duplicate events: an `event_id` is remembered for 1 hour, and a message without an `event_id` gets the key `NOID-<partition>-<offset>` so it is never merged with another. Then check which stores and products exist in Silver. Then list the broken rules of each row: quarantine rules in `reasons`, warn rules in `dq_flags`. Nothing is dropped yet.

# COMMAND ----------

@dlt.view(name="inventory_events_typed")
def inventory_events_typed():
    """Inventory events from Bronze: parsed, de-duplicated, with the foreign-key checks and the broken rules of each row."""
    in_stores = (
        spark.read.table(f"{SILVER}.stores")
        .select(F.col("store_id").alias("s_id"))
        .distinct()
        .withColumn("_in_stores", F.lit(True))
    )
    in_products = (
        spark.read.table(f"{SILVER}.products")
        .select(F.col("product_id").alias("p_id"))
        .distinct()
        .withColumn("_in_products", F.lit(True))
    )
    typed = (
        spark.readStream.table(f"{BRONZE}.bronze_store_inventory_events")
        .withColumn("p", F.from_json("_raw_payload", INVENTORY_SCHEMA))
        .select(
            "p.*",
            "_raw_payload",
            "_kafka_topic",
            "_kafka_partition",
            "_kafka_offset",
            "_kafka_timestamp",
            "_ingested_at",
        )
        .withColumn(
            "dedupe_key",
            F.coalesce(
                "event_id",
                F.concat(
                    F.lit("NOID-"),
                    F.col("_kafka_partition").cast("string"),
                    F.lit("-"),
                    F.col("_kafka_offset").cast("string"),
                ),
            ),
        )
        .withColumn("event_time_capped", F.least("event_timestamp", "_kafka_timestamp"))
        .withWatermark("event_time_capped", "1 hour")
        .dropDuplicatesWithinWatermark(["dedupe_key"])
        .selectExpr(
            "event_id",
            "event_type",
            "event_timestamp",
            "to_date(event_timestamp) AS event_date",
            "store_id",
            "product_id",
            "quantity_change",
            "reason_code",
            "try_parse_json(_raw_payload) IS NOT NULL AS _is_valid_json",
            "_kafka_timestamp",
            "_raw_payload AS raw_record",
            "concat_ws('/', _kafka_topic, cast(_kafka_partition AS string), cast(_kafka_offset AS string)) AS source_file",
            "_ingested_at AS ingestion_ts",
        )
        .join(in_stores, F.col("store_id") == F.col("s_id"), "left")
        .drop("s_id")
        .join(in_products, F.col("product_id") == F.col("p_id"), "left")
        .drop("p_id")
    )
    failed_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in inventory_events_quarantine.items()
    ]
    warned_rules = [
        F.when(~F.coalesce(F.expr(rule), F.lit(True)), F.lit(name))
        for name, rule in inventory_events_warn.items()
    ]
    warned = F.array_compact(F.array(*warned_rules))
    return (
        typed
        .withColumn("reasons", F.array_compact(F.array(*failed_rules)))
        .withColumn("dq_flags", F.when(F.size(warned) > 0, F.concat_ws(",", warned)))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### inventory_events: steps 2 to 4
# MAGIC **Step 2, `inventory_events_checked`:** the built-in expectations remove every row that breaks a quarantine rule and only count the rows that break a warn rule. The pipeline's Expectations tab shows these counts. The table is temporary, so it is not published.
# MAGIC
# MAGIC **Step 3, `inventory_events`:** the Silver table. The rows that passed, without the helper columns.
# MAGIC
# MAGIC **Step 4, `quarantine.inventory_events`:** every row that broke a quarantine rule, with the broken rules in `reasons`, the original record in `raw_record` and the file it came from.

# COMMAND ----------

@dlt.table(name="inventory_events_checked", temporary=True)
@dlt.expect_all_or_drop(inventory_events_quarantine)
@dlt.expect_all(inventory_events_warn)
def inventory_events_checked():
    """Rows that passed the inventory_events quarantine rules; warn rules are only counted."""
    return dlt.read_stream("inventory_events_typed")


@dlt.table(
    name="inventory_events",
    comment=(
        "Purpose: validated store inventory movements (restock, adjustment, write-off). "
        "Grain: one row per event_id. "
        "Source: bronze Kafka topic store_inventory_events. "
        "Owner: Silver team. "
        "Quality: rules in silver_kafka.py. "
        "quantity_change is signed: positive adds stock, negative removes stock."
    ),
    table_properties={"quality": "silver"},
)
def silver_inventory_events():
    """The inventory_events rows that passed, without the helper columns."""
    return (
        dlt.read_stream("inventory_events_checked")
        .drop(
            "reasons", "raw_record", "source_file", "_is_valid_json",
            "_kafka_timestamp", "_in_stores", "_in_products",
        )
    )


@dlt.table(
    name="quarantine.inventory_events",
    comment="Rows rejected from silver.inventory_events with the broken rules and the raw record. Engineers only.",
    table_properties={"quality": "quarantine"},
)
def quarantine_inventory_events():
    """The inventory_events rows that broke at least one quarantine rule."""
    return (
        dlt.read_stream("inventory_events_typed")
        .where("size(reasons) > 0")
        .select(
            F.lit("inventory_events").alias("dataset"),
            "reasons",
            "raw_record",
            "source_file",
            "ingestion_ts",
        )
    )
