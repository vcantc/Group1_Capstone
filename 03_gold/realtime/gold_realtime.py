# Databricks notebook source
# MAGIC %md
# MAGIC # Gold real-time: online orders per minute and inventory movements
# MAGIC Tables: fact_online_orders, fact_inventory_events, agg_orders_per_minute, agg_payment_mix_minute.
# MAGIC
# MAGIC Pipeline `gold_realtime`. This notebook is its only source file. Pipeline settings: `source_catalog` (the catalog that holds the Silver and Gold tables) and default schema `gold`.
# MAGIC
# MAGIC **Run `gold_batch` once first.** The order lines are joined to the dimensions it builds. Run this pipeline every few minutes (or in continuous mode) to reach the 5 minute freshness target.
# MAGIC
# MAGIC | Table | Type | Why |
# MAGIC |---|---|---|
# MAGIC | `fact_online_orders`, `fact_inventory_events` | streaming tables | Read `silver.online_orders` and `silver.inventory_events` as streams and add the keys of the dimension versions valid on the event date |
# MAGIC | `agg_orders_per_minute`, `agg_payment_mix_minute` | materialized views | Built on `fact_online_orders`, so a late event lands in its own minute and the totals tie out to the fact |
# MAGIC
# MAGIC `fact_sales` in `gold_batch` also contains the online lines, signed by cancellation. This fact keeps the amounts as they were sent, because the real-time dashboard shows the orders themselves.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC `SILVER` and `GOLD` are the schemas that hold the Silver and Gold tables. `as_of` joins a table to the dimension version that was valid on a given date, exactly as in `gold_batch`.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

SILVER = spark.conf.get("source_catalog") + ".silver"
GOLD_SCHEMA = spark.conf.get("source_catalog") + ".gold"
GOLD = {"quality": "gold"}


def as_of(df, date_col, dim, id_col, dim_id=None, **take):
    """Left join to the version of `dim` that was valid on `date_col`. take: new_name="dimension_column"."""
    d = dim.select(
        F.col(dim_id or id_col).alias("_id"),
        F.col("effective_from").alias("_from"),
        F.col("effective_to").alias("_to"),
        *[F.col(source).alias(name) for name, source in take.items()],
    )
    valid = (F.col(id_col) == F.col("_id")) & (F.col(date_col) >= F.col("_from")) & (F.col(date_col) < F.col("_to"))
    return df.join(d, valid, "left").drop("_id", "_from", "_to")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_online_orders
# MAGIC Online order events for the real-time dashboard. Source: `silver.online_orders`.
# MAGIC
# MAGIC **Grain:** one row per order event line. `order_event_key = xxhash64(event_id)`.
# MAGIC
# MAGIC `is_cancelled` is true for an `ORDER_CANCELLED` event. `event_ts` is when the order event happened and `event_minute` is that time cut to the minute. Quantity and amounts are as sent, so a cancellation is positive here and the sign is applied in `agg_orders_per_minute`.

# COMMAND ----------

@dlt.table(
    name="fact_online_orders",
    comment=(
        "Purpose: online order events for the real-time dashboard. "
        "Grain: one row per order event line. Key: order_event_key = xxhash64(event_id). "
        "Source: silver.online_orders and the gold dimensions. "
        "Owner: Gold team. "
        "Quality: order_event_key is unique, checked in gold_tests.py. "
        "Amounts as sent; is_cancelled marks a cancellation of an earlier order."
    ),
    table_properties=GOLD,
)
def fact_online_orders():
    dimension = lambda name: spark.read.table(f"{GOLD_SCHEMA}.{name}")
    o = spark.readStream.table(f"{SILVER}.online_orders")
    o = as_of(o, "event_date", dimension("dim_product"), "product_id", product_key="product_key")
    o = as_of(o, "event_date", dimension("dim_customer"), "customer_id", customer_key="customer_key")
    o = as_of(o, "event_date", dimension("dim_store"), "store_id", store_key="store_key", region_id="region_id")
    o = as_of(o, "event_date", dimension("dim_region"), "region_id", region_key="region_key").drop("region_id")
    return o.selectExpr(
        "xxhash64(event_id) AS order_event_key",
        "event_id",
        "order_id",
        "event_type",
        "event_type = 'ORDER_CANCELLED' AS is_cancelled",
        "event_timestamp AS event_ts",
        "date_trunc('minute', event_timestamp) AS event_minute",
        "CAST(date_format(event_date, 'yyyyMMdd') AS INT) AS date_key",
        "customer_key",
        "product_key",
        "store_key",
        "region_key",
        "quantity",
        "unit_price",
        "discount_amount",
        "order_amount",
        "payment_method",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_inventory_events
# MAGIC Store inventory movements (restock, adjustment, write-off). Source: `silver.inventory_events`.
# MAGIC
# MAGIC **Grain:** one row per inventory event. `inventory_event_key = xxhash64(event_id)`.
# MAGIC
# MAGIC `quantity_change` is signed: positive adds stock, negative removes stock.

# COMMAND ----------

@dlt.table(
    name="fact_inventory_events",
    comment=(
        "Purpose: store inventory movements (restock, adjustment, write-off). "
        "Grain: one row per inventory event. Key: inventory_event_key = xxhash64(event_id). "
        "Source: silver.inventory_events and the gold dimensions. "
        "Owner: Gold team. "
        "Quality: inventory_event_key is unique, checked in gold_tests.py. "
        "quantity_change is signed: positive adds stock."
    ),
    table_properties=GOLD,
)
def fact_inventory_events():
    dimension = lambda name: spark.read.table(f"{GOLD_SCHEMA}.{name}")
    e = spark.readStream.table(f"{SILVER}.inventory_events")
    e = as_of(e, "event_date", dimension("dim_product"), "product_id", product_key="product_key")
    e = as_of(e, "event_date", dimension("dim_store"), "store_id", store_key="store_key")
    return e.selectExpr(
        "xxhash64(event_id) AS inventory_event_key",
        "event_id",
        "event_timestamp AS event_ts",
        "CAST(date_format(event_date, 'yyyyMMdd') AS INT) AS date_key",
        "store_key",
        "product_key",
        "event_type",
        "quantity_change",
        "reason_code",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Per-minute tables
# MAGIC | Table | Grain | Used for |
# MAGIC |---|---|---|
# MAGIC | `agg_orders_per_minute` | minute | Orders, revenue, active customers and the latest event time |
# MAGIC | `agg_payment_mix_minute` | minute, payment method | Orders and revenue by payment method |
# MAGIC
# MAGIC **Orders** = distinct `order_id` with an `ORDER_PLACED` event in the minute. **Revenue** = placed `order_amount` minus cancelled `order_amount` in the minute. **Active customers** = distinct customers with an order event in the minute.

# COMMAND ----------

@dlt.table(
    name="agg_orders_per_minute",
    comment=(
        "Purpose: orders, revenue and active customers per minute. "
        "Grain: event_minute. "
        "Source: gold.fact_online_orders. "
        "Owner: Gold team. "
        "Quality: orders_placed over all minutes equals the distinct placed orders of the fact, checked in gold_tests.py. "
        "revenue = placed order_amount minus cancelled order_amount."
    ),
    table_properties=GOLD,
)
def agg_orders_per_minute():
    return dlt.read("fact_online_orders").groupBy("event_minute").agg(
        F.expr("count(DISTINCT CASE WHEN event_type = 'ORDER_PLACED' THEN order_id END)").alias("orders_placed"),
        F.expr("count(CASE WHEN event_type = 'ORDER_PLACED' THEN 1 END)").alias("order_lines"),
        F.expr("count(DISTINCT CASE WHEN event_type = 'ORDER_CANCELLED' THEN order_id END)").alias("orders_cancelled"),
        F.expr(
            "CAST(sum(CASE WHEN event_type = 'ORDER_PLACED' THEN order_amount "
            "WHEN event_type = 'ORDER_CANCELLED' THEN -order_amount END) AS DECIMAL(18,2))"
        ).alias("revenue"),
        F.countDistinct("customer_key").alias("active_customers"),
        F.max("event_ts").alias("latest_event_ts"),
    )


@dlt.table(
    name="agg_payment_mix_minute",
    comment=(
        "Purpose: orders and revenue by payment method per minute. "
        "Grain: event_minute, payment_method. "
        "Source: gold.fact_online_orders. "
        "Owner: Gold team. "
        "Quality: same source and revenue rule as agg_orders_per_minute."
    ),
    table_properties=GOLD,
)
def agg_payment_mix_minute():
    return dlt.read("fact_online_orders").groupBy("event_minute", "payment_method").agg(
        F.expr("count(DISTINCT CASE WHEN event_type = 'ORDER_PLACED' THEN order_id END)").alias("orders"),
        F.expr(
            "CAST(sum(CASE WHEN event_type = 'ORDER_PLACED' THEN order_amount "
            "WHEN event_type = 'ORDER_CANCELLED' THEN -order_amount END) AS DECIMAL(18,2))"
        ).alias("revenue"),
    )
