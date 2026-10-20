"""Gold transformations as plain DataFrame functions (no dlt import), shared by the Gold pipelines and the unit tests.

Dimensions are SCD Type 2: every version has effective_from, effective_to (end exclusive) and is_current. A fact takes the
version that was valid on its event date (as_of). Surrogate keys are xxhash64 hashes, so a rebuild gives the same keys.
Every dimension has one UNKNOWN row with key -1, so a fact never loses a row to a missing key.
Measures are signed by quantity: an ORDER_CANCELLED line has a negative quantity and reduces every total.
Money columns are DECIMAL(18,2); ratios (margin, growth, return rate) are DECIMAL(10,4) fractions (0.25 = 25%).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType

UNKNOWN_KEY = -1
FIRST_FROM = "1900-01-01"   # a key's first version explains all earlier facts (initial load); see gold-plan.md
OPEN_END = "9999-12-31"


# ----------------------------------------------------------------------------- small helpers
def key(*cols):
    """Surrogate key from the business key columns."""
    return F.xxhash64(*[F.col(c) if isinstance(c, str) else c for c in cols])


def date_key(c):
    """INT yyyymmdd for a DATE or TIMESTAMP column; -1 when it is NULL."""
    c = F.col(c) if isinstance(c, str) else c
    return F.coalesce(F.date_format(c, "yyyyMMdd").cast("int"), F.lit(UNKNOWN_KEY))


def money(c):
    return c.cast("decimal(18,2)")


def ratio(num, den):
    """num / den as a DECIMAL(10,4) fraction; NULL when den is 0 or NULL."""
    num, den = (F.col(x) if isinstance(x, str) else x for x in (num, den))
    return F.when(den != 0, num / den).cast("decimal(10,4)")


def with_unknown(df, key_col, **values):
    """Adds the UNKNOWN row: key -1, string columns 'UNKNOWN', other columns NULL unless given in values."""
    schema = StructType([StructField(f.name, f.dataType, True) for f in df.schema.fields])
    row = {f.name: ("UNKNOWN" if f.dataType.simpleString() == "string" else None) for f in schema.fields}
    row.update({key_col: UNKNOWN_KEY, **values})
    unknown = df.sparkSession.createDataFrame([tuple(row[f.name] for f in schema.fields)], schema)
    return df.unionByName(unknown)


def lookup(df, dim, left_col, dim_col, take):
    """Left join on a surrogate key. take = {dim column: output name}; *_key outputs become -1 when there is no match."""
    picked = dim.where(F.col(dim_col).isNotNull()).select(F.col(dim_col).alias("_lk_id"), *[F.col(c).alias(f"_lk_{c}") for c in take])
    out = df.join(F.broadcast(picked), F.col(left_col) == F.col("_lk_id"), "left")
    for c, name in take.items():
        v = F.col(f"_lk_{c}")
        out = out.withColumn(name, F.coalesce(v, F.lit(UNKNOWN_KEY)) if name.endswith("_key") else v)
    return out.drop("_lk_id", *[f"_lk_{c}" for c in take])


def as_of(df, dim, id_col, date_col, take, dim_id=None):
    """Left join to the dimension version valid on date_col (effective_to exclusive).

    take = {dim column: output name}; *_key outputs become -1 when no version matches. dim_id = business key column
    of the dimension when its name differs from id_col."""
    d = dim.where(F.col(dim_id or id_col).isNotNull()).select(
        F.col(dim_id or id_col).alias("_d_id"), F.col("effective_from").alias("_d_from"), F.col("effective_to").alias("_d_to"),
        *[F.col(c).alias(f"_d_{c}") for c in take])
    cond = (F.col(id_col) == F.col("_d_id")) & (F.col(date_col) >= F.col("_d_from")) & (F.col(date_col) < F.col("_d_to"))
    out = df.join(F.broadcast(d), cond, "left")
    for c, name in take.items():
        v = F.col(f"_d_{c}")
        out = out.withColumn(name, F.coalesce(v, F.lit(UNKNOWN_KEY)) if name.endswith("_key") else v)
    return out.drop("_d_id", "_d_from", "_d_to", *[f"_d_{c}" for c in take])


# ----------------------------------------------------------------------------- dimensions
CUSTOMER_COLS = ["customer_id", "customer_acct_num", "first_name", "last_name", "customer_address", "customer_city",
                 "customer_state_province", "customer_postal_code", "customer_country", "birthdate", "marital_status",
                 "yearly_income", "gender", "total_children", "num_children_at_home", "education", "acct_open_date",
                 "member_card", "occupation", "homeowner", "email", "phone"]

# One entry per SCD2 dimension: Silver source (already an AUTO CDC SCD2 table), business key and output columns.
DIMENSIONS = {
    "dim_region": {"silver": "regions", "id": "region_id",
                   "about": "Sales districts and regions; the row filter works on sales_region.",
                   "columns": ["region_id", "sales_district", "sales_region"]},
    "dim_store": {"silver": "stores", "id": "store_id",
                  "about": "Store master data with its region_id and the grocery share of the floor area.",
                  "columns": ["store_id", "region_id", "store_name", "store_type", "store_street_address", "store_city",
                              "store_state", "store_country", "store_phone", "first_opened_date", "last_remodel_date",
                              "total_sqft", "grocery_sqft", ratio("grocery_sqft", "total_sqft").alias("grocery_pct")]},
    "dim_product": {"silver": "products", "id": "product_id",
                    "about": "Product attributes, price and cost as they were over time. unit_cost is FINANCIAL.",
                    "columns": ["product_id", "product_brand", "product_name", "product_sku", "product_category",
                                F.col("product_retail_price").alias("retail_price"), F.col("product_cost").alias("unit_cost"),
                                F.col("product_weight").alias("weight"), F.col("recyclable").alias("is_recyclable"),
                                F.col("low_fat").alias("is_low_fat")]},
    "dim_promotion": {"silver": "promotions", "id": "promotion_id",
                      "about": "Percent-off promotions by brand, date range and region; sales_region NULL means all regions.",
                      "columns": ["promotion_id", "promotion_name", "promotion_type", "discount_pct", "start_date", "end_date",
                                  "product_brand", "sales_region"],
                      "unknown": {"product_brand": None, "sales_region": None}},   # the UNKNOWN row must never match a sale
    "dim_customer": {"silver": "customers", "id": "customer_id",
                     "about": "Customer history: one row per version with its validity dates. Contains PII.",
                     "columns": CUSTOMER_COLS},
}


def dim_date(calendar):
    d = F.col("date")
    out = calendar.where(d.isNotNull()).select(
        date_key(d).alias("date_key"), d.alias("date"), F.year(d).alias("year"), F.quarter(d).alias("quarter"),
        F.month(d).alias("month"), F.date_format(d, "MMMM").alias("month_name"),
        F.date_format(d, "yyyy-MM").alias("year_month"), F.weekofyear(d).alias("week_of_year"),
        F.dayofmonth(d).alias("day_of_month"), (F.expr("weekday(`date`)") + 1).alias("day_of_week"),   # 1 = Monday
        F.date_format(d, "EEEE").alias("day_name"), F.dayofweek(d).isin(1, 7).alias("is_weekend"))
    return with_unknown(out, "date_key")


def scd2_dim(history, key_name, id_col, columns, **unknown):
    """Dimension rows from a Silver SCD2 table (AUTO CDC columns __START_AT, __END_AT).

    A key's first version is valid from 1900-01-01, later ones from their own start date; effective_to is the next
    version's start (end exclusive) or 9999-12-31 while open. Dates have day grain, so a version replaced on the day it
    started is dropped. The surrogate key hashes the business key and the exact start time."""
    first = F.row_number().over(Window.partitionBy(id_col).orderBy("__START_AT")) == 1
    h = (history.where(F.col(id_col).isNotNull())
                .withColumn("effective_from", F.when(first, F.lit(FIRST_FROM).cast("date")).otherwise(F.to_date("__START_AT")))
                .withColumn("effective_to", F.coalesce(F.to_date("__END_AT"), F.lit(OPEN_END).cast("date")))
                .withColumn("is_current", F.col("__END_AT").isNull())
                .where("effective_from < effective_to"))
    out = h.select(key(id_col, "__START_AT").alias(key_name), *columns, "effective_from", "effective_to", "is_current")
    return with_unknown(out, key_name, **unknown)


# ----------------------------------------------------------------------------- facts
FACT_SALES_COLS = ["sales_key", "sales_channel", "sale_type", "date_key", "sale_ts", "customer_key", "product_key",
                   "store_key", "region_key", "promotion_key", "checkout_type", "txn_id", "order_id", "event_id",
                   "quantity", "unit_price", "unit_cost", "gross_sales", "discount_amount", "net_sales", "cost_amount",
                   "profit"]


def _finish_sales(df):
    """Adds net_sales and profit (from the rounded parts, so the row identities hold exactly) and orders the columns."""
    return (df.withColumn("net_sales", money(F.col("gross_sales") - F.col("discount_amount")))
              .withColumn("profit", money(F.col("net_sales") - F.col("cost_amount")))
              .select(*FACT_SALES_COLS))


def with_store_region(df, date_col, stores, regions):
    """store_key, region_key and _region (sales_region) of the store and region versions valid on date_col."""
    df = as_of(df, stores, "store_id", date_col, {"store_key": "store_key", "region_id": "_region_id"})
    return as_of(df, regions, "_region_id", date_col, {"region_key": "region_key", "sales_region": "_region"}, dim_id="region_id")


def best_promotion(lines, promotions):
    """Per _line_id the applicable promotion with the highest discount_pct (lowest promotion_id on a tie).

    A promotion applies when its version is valid on _date, _date is within its start and end dates, _brand is its brand
    and its region is NULL (all regions) or _region. lines needs _line_id, _date, _brand and _region."""
    p = promotions.where(F.col("promotion_id").isNotNull()).select(
        F.col("promotion_key").alias("_p_key"), F.col("promotion_id").alias("_p_id"), F.col("discount_pct").alias("_p_pct"),
        F.col("start_date").alias("_p_start"), F.col("end_date").alias("_p_end"), F.col("product_brand").alias("_p_brand"),
        F.col("sales_region").alias("_p_region"), F.col("effective_from").alias("_p_from"), F.col("effective_to").alias("_p_to"))
    applies = ((F.col("_brand") == F.col("_p_brand")) & F.col("_date").between(F.col("_p_start"), F.col("_p_end"))
               & (F.col("_date") >= F.col("_p_from")) & (F.col("_date") < F.col("_p_to"))
               & (F.col("_p_region").isNull() | (F.col("_p_region") == F.col("_region"))))
    best = Window.partitionBy("_line_id").orderBy(F.col("_p_pct").desc(), F.col("_p_id"))
    return (lines.select("_line_id", "_date", "_brand", "_region").join(F.broadcast(p), applies)
                 .withColumn("_rn", F.row_number().over(best)).filter("_rn = 1")
                 .select("_line_id", F.col("_p_key").alias("promotion_key"), F.col("_p_pct").alias("discount_pct")))


def store_sales(transactions, products, stores, regions, customers, promotions):
    """silver.transactions as fact_sales rows. Price and cost are the product version valid on the sale date."""
    d = "transaction_date"
    t = as_of(transactions, products, "product_id", d,
              {"product_key": "product_key", "retail_price": "unit_price", "unit_cost": "unit_cost", "product_brand": "_brand"})
    t = with_store_region(t, d, stores, regions)
    t = as_of(t, customers, "customer_id", d, {"customer_key": "customer_key"})
    t = t.withColumn("_line_id", F.col("txn_id")).withColumn("_date", F.col(d))
    t = t.join(best_promotion(t, promotions), "_line_id", "left")
    t = (t.withColumn("gross_sales", money(F.col("quantity") * F.col("unit_price")))
          .withColumn("discount_amount", money(F.coalesce(F.col("gross_sales") * F.col("discount_pct") / 100, F.lit(0))))
          .withColumn("cost_amount", money(F.col("quantity") * F.col("unit_cost")))
          .withColumn("sales_key", key(F.lit("STORE"), F.col("txn_id")))
          .withColumn("sales_channel", F.lit("STORE")).withColumn("sale_type", F.lit("SALE"))
          .withColumn("date_key", date_key(d)).withColumn("sale_ts", F.col(d).cast("timestamp"))
          .withColumn("order_id", F.lit(None).cast("string")).withColumn("event_id", F.lit(None).cast("string")))
    return _finish_sales(t)


def _online_lines(orders, products, stores, regions, customers):
    """Online order events with product, store, region and customer keys (shared by fact_sales and fact_online_orders)."""
    o = as_of(orders, products, "product_id", "event_date", {"product_key": "product_key", "unit_cost": "unit_cost"})
    o = with_store_region(o, "event_date", stores, regions)
    return as_of(o, customers, "customer_id", "event_date", {"customer_key": "customer_key"})


def online_sales(orders, products, stores, regions, customers):
    """silver.online_orders as fact_sales rows; an ORDER_CANCELLED line is the same line with a negative quantity."""
    o = _online_lines(orders, products, stores, regions, customers)
    sign = F.when(F.col("event_type") == "ORDER_CANCELLED", F.lit(-1)).otherwise(F.lit(1))
    o = (o.withColumn("quantity", (F.col("quantity") * sign).cast("int"))
          .withColumn("gross_sales", money(F.col("quantity") * F.col("unit_price")))
          .withColumn("discount_amount", money(F.coalesce(F.col("discount_amount"), F.lit(0)) * sign))
          .withColumn("cost_amount", money(F.col("quantity") * F.col("unit_cost")))
          .withColumn("sales_key", key(F.lit("ONLINE"), F.col("event_id")))
          .withColumn("sales_channel", F.lit("ONLINE")).withColumn("sale_type", F.col("event_type"))
          .withColumn("date_key", date_key("event_date")).withColumn("sale_ts", F.col("event_timestamp"))
          .withColumn("promotion_key", F.lit(None).cast("bigint"))
          .withColumn("checkout_type", F.lit(None).cast("string")).withColumn("txn_id", F.lit(None).cast("string")))
    return _finish_sales(o)


def fact_sales(transactions, orders, products, stores, regions, customers, promotions):
    """One row per product line sold, from either a store receipt or an online order event."""
    return (store_sales(transactions, products, stores, regions, customers, promotions)
            .unionByName(online_sales(orders, products, stores, regions, customers)))


def fact_returns(returns, products, stores, regions):
    r = as_of(returns, products, "product_id", "return_date",
              {"product_key": "product_key", "retail_price": "_price", "unit_cost": "_cost"})
    r = with_store_region(r, "return_date", stores, regions)
    return r.select(key("return_id").alias("return_key"), date_key("return_date").alias("date_key"), "product_key",
                    "store_key", "region_key", "quantity", "return_reason",
                    money(F.col("quantity") * F.col("_price")).alias("return_value"),
                    money(F.col("quantity") * F.col("_cost")).alias("return_cost"))


def fact_online_orders(orders, products, stores, regions, customers):
    """Order event lines for the real-time dashboard (quantity and amounts as sent; is_cancelled tells the sign)."""
    o = _online_lines(orders, products, stores, regions, customers)
    return o.select(key("event_id").alias("order_event_key"), "event_id", "order_id", "event_type",
                    (F.col("event_type") == "ORDER_CANCELLED").alias("is_cancelled"),
                    F.col("event_timestamp").alias("event_ts"), F.date_trunc("minute", "event_timestamp").alias("event_minute"),
                    date_key("event_date").alias("date_key"), "customer_key", "product_key", "store_key", "region_key",
                    "quantity", "unit_price", "discount_amount", "order_amount", "payment_method")


def fact_inventory_events(events, products, stores):
    e = as_of(events, products, "product_id", "event_date", {"product_key": "product_key"})
    e = as_of(e, stores, "store_id", "event_date", {"store_key": "store_key"})
    return e.select(key("event_id").alias("inventory_event_key"), "event_id", F.col("event_timestamp").alias("event_ts"),
                    date_key("event_date").alias("date_key"), "store_key", "product_key", "event_type",
                    "quantity_change", "reason_code")
