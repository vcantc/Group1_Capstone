# Databricks notebook source
# MAGIC %md
# MAGIC # Gold batch: dimensions, sales and returns facts, business tables
# MAGIC Tables: dim_date, dim_region, dim_store, dim_product, dim_promotion, dim_customer, fact_sales, fact_returns, nine `agg_*` tables and metric_definitions.
# MAGIC
# MAGIC Pipeline `gold_batch`. This notebook is its only source file. Pipeline settings: `source_catalog` (the catalog that holds the Silver tables) and default schema `gold`.
# MAGIC
# MAGIC **Run `silver_batch` and `silver_streaming` first.** Run this pipeline before `gold_realtime`, which reads the dimensions built here.
# MAGIC
# MAGIC Every table is a materialized view over Silver (or over another Gold table), so every total ties back to `fact_sales` and `fact_returns`.
# MAGIC
# MAGIC | Rule | What it means |
# MAGIC |---|---|
# MAGIC | Dimensions are SCD Type 2 | Every version has `effective_from`, `effective_to` (end excluded) and `is_current`. A fact takes the version that was valid on its own date |
# MAGIC | First version | It is valid from 1900-01-01, so it also explains facts older than the first change |
# MAGIC | Surrogate keys | `xxhash64` of the business key (and the version start), so a rebuild gives the same keys |
# MAGIC | No UNKNOWN rows | Silver already quarantines rows with a missing or unknown key. A key that is still NULL in Gold means a lost join, and `gold_tests.py` fails on it |
# MAGIC | Measures are signed | A cancelled online line has a negative quantity and reduces every total |
# MAGIC | Number types | Money is `DECIMAL(18,2)`. Ratios are `DECIMAL(10,4)` fractions (0.25 = 25 %) |
# MAGIC
# MAGIC Gold reads only Silver. It never reads Bronze or quarantine.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC `SILVER` is the schema that holds the Silver tables. The pipeline setting `source_catalog` tells us which catalog it is in.
# MAGIC
# MAGIC `versions` gives every row of a Silver SCD Type 2 table its validity dates. `as_of` joins a table to the dimension version that was valid on a given date.

# COMMAND ----------

import dlt
from pyspark.sql import Window
from pyspark.sql import functions as F

SILVER = spark.conf.get("source_catalog") + ".silver"
GOLD = {"quality": "gold"}


def versions(table, id_col):
    """A Silver SCD2 table with effective_from, effective_to (end excluded) and is_current.

    The first version of a key is valid from 1900-01-01. A version that starts and ends on the same day is dropped,
    because the dates have day grain."""
    first = F.row_number().over(Window.partitionBy(id_col).orderBy("__START_AT")) == 1
    return (
        spark.read.table(f"{SILVER}.{table}")
        .where(f"{id_col} IS NOT NULL")
        .withColumn("effective_from", F.when(first, F.lit("1900-01-01").cast("date")).otherwise(F.to_date("__START_AT")))
        .withColumn("effective_to", F.coalesce(F.to_date("__END_AT"), F.lit("9999-12-31").cast("date")))
        .withColumn("is_current", F.col("__END_AT").isNull())
        .where("effective_from < effective_to")
    )


def as_of(df, date_col, dim, id_col, dim_id=None, **take):
    """Left join to the version of `dim` that was valid on `date_col`.

    `id_col` is the business key in df, `dim_id` the same key in the dimension when its name differs.
    `take` copies dimension columns: new_name="dimension_column"."""
    d = dim.select(
        F.col(dim_id or id_col).alias("_id"),
        F.col("effective_from").alias("_from"),
        F.col("effective_to").alias("_to"),
        *[F.col(source).alias(name) for name, source in take.items()],
    )
    valid = (F.col(id_col) == F.col("_id")) & (F.col(date_col) >= F.col("_from")) & (F.col(date_col) < F.col("_to"))
    return df.join(d, valid, "left").drop("_id", "_from", "_to")


def with_store_region(df, date_col, stores, regions):
    """Adds store_key, region_key and sales_region of the store and region versions valid on `date_col`."""
    df = as_of(df, date_col, stores, "store_id", store_key="store_key", region_id="region_id")
    df = as_of(df, date_col, regions, "region_id", region_key="region_key", sales_region="sales_region")
    return df.drop("region_id")


def total(column):
    """sum(column) as DECIMAL(18,2), named like the column."""
    return F.expr(f"CAST(sum({column}) AS DECIMAL(18,2)) AS {column}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensions
# MAGIC One row per version of a business key. Source: the Silver table of the same name (SCD Type 2 by AUTO CDC). The date dimension is not versioned.
# MAGIC
# MAGIC | Dimension | Silver source | Business key | Business names |
# MAGIC |---|---|---|---|
# MAGIC | `dim_date` | `calendar` | `date` | |
# MAGIC | `dim_region` | `regions` | `region_id` | |
# MAGIC | `dim_store` | `stores` | `store_id` | |
# MAGIC | `dim_product` | `products` | `product_id` | `retail_price`, `unit_cost`, `weight`, `is_recyclable`, `is_low_fat` |
# MAGIC | `dim_promotion` | `promotions` | `promotion_id` | |
# MAGIC | `dim_customer` | `customers` | `customer_id` | |
# MAGIC
# MAGIC `unit_cost` is financial data and `dim_customer` holds personal data. The governance notebook tags and masks them.

# COMMAND ----------

@dlt.table(
    name="dim_date",
    comment=(
        "Purpose: calendar attributes for every day. "
        "Grain: one row per date. Key: date_key = yyyymmdd as INT. "
        "Source: silver.calendar. "
        "Owner: Gold team. "
        "Quality: date_key is unique, checked in gold_tests.py."
    ),
    table_properties=GOLD,
)
def dim_date():
    return (
        spark.read.table(f"{SILVER}.calendar")
        .where("`date` IS NOT NULL")
        .dropDuplicates(["date"])
        .selectExpr(
            "CAST(date_format(`date`, 'yyyyMMdd') AS INT) AS date_key",
            "`date`",
            "year(`date`) AS year",
            "quarter(`date`) AS quarter",
            "month(`date`) AS month",
            "date_format(`date`, 'MMMM') AS month_name",
            "date_format(`date`, 'yyyy-MM') AS year_month",
            "date_format(`date`, 'EEEE') AS day_name",
            "dayofweek(`date`) IN (1, 7) AS is_weekend",
        )
    )


@dlt.table(
    name="dim_region",
    comment=(
        "Purpose: sales districts and their sales region. "
        "Grain: one row per region_id and version. Key: region_key = xxhash64(region_id, version start). "
        "Source: silver.regions. "
        "Owner: Gold team. "
        "Quality: region_key is unique, checked in gold_tests.py. "
        "The regional row filter works on sales_region."
    ),
    table_properties=GOLD,
)
def dim_region():
    return versions("regions", "region_id").selectExpr(
        "xxhash64(region_id, __START_AT) AS region_key",
        "region_id",
        "sales_district",
        "sales_region",
        "effective_from",
        "effective_to",
        "is_current",
    )


@dlt.table(
    name="dim_store",
    comment=(
        "Purpose: store master data with its region. "
        "Grain: one row per store_id and version. Key: store_key = xxhash64(store_id, version start). "
        "Source: silver.stores. "
        "Owner: Gold team. "
        "Quality: store_key is unique, checked in gold_tests.py."
    ),
    table_properties=GOLD,
)
def dim_store():
    return versions("stores", "store_id").selectExpr(
        "xxhash64(store_id, __START_AT) AS store_key",
        "store_id",
        "region_id",
        "store_name",
        "store_type",
        "store_street_address",
        "store_city",
        "store_state",
        "store_country",
        "store_phone",
        "first_opened_date",
        "last_remodel_date",
        "total_sqft",
        "grocery_sqft",
        "effective_from",
        "effective_to",
        "is_current",
    )


@dlt.table(
    name="dim_product",
    comment=(
        "Purpose: product attributes, price and cost as they were over time. "
        "Grain: one row per product_id and version. Key: product_key = xxhash64(product_id, version start). "
        "Source: silver.products. "
        "Owner: Gold team. "
        "Quality: product_key is unique, checked in gold_tests.py. "
        "unit_cost is FINANCIAL."
    ),
    table_properties=GOLD,
)
def dim_product():
    return versions("products", "product_id").selectExpr(
        "xxhash64(product_id, __START_AT) AS product_key",
        "product_id",
        "product_brand",
        "product_name",
        "product_sku",
        "product_category",
        "product_retail_price AS retail_price",
        "product_cost AS unit_cost",
        "product_weight AS weight",
        "recyclable AS is_recyclable",
        "low_fat AS is_low_fat",
        "effective_from",
        "effective_to",
        "is_current",
    )


@dlt.table(
    name="dim_promotion",
    comment=(
        "Purpose: percent-off promotions by brand, date range and region; an empty sales_region means all regions. "
        "Grain: one row per promotion_id and version. Key: promotion_key = xxhash64(promotion_id, version start). "
        "Source: silver.promotions. "
        "Owner: Gold team. "
        "Quality: promotion_key is unique, checked in gold_tests.py."
    ),
    table_properties=GOLD,
)
def dim_promotion():
    return versions("promotions", "promotion_id").selectExpr(
        "xxhash64(promotion_id, __START_AT) AS promotion_key",
        "promotion_id",
        "promotion_name",
        "promotion_type",
        "discount_pct",
        "start_date",
        "end_date",
        "product_brand",
        "sales_region",
        "effective_from",
        "effective_to",
        "is_current",
    )


@dlt.table(
    name="dim_customer",
    comment=(
        "Purpose: customer history, one row per version with its validity dates. "
        "Grain: one row per customer_id and version. Key: customer_key = xxhash64(customer_id, version start). "
        "Source: silver.customers. "
        "Owner: Gold team. "
        "Quality: exactly one current row per customer, checked in gold_tests.py. "
        "Contains personal data (PII); see the governance notebook for masks and tags."
    ),
    table_properties=GOLD,
)
def dim_customer():
    return versions("customers", "customer_id").selectExpr(
        "xxhash64(customer_id, __START_AT) AS customer_key",
        "customer_id",
        "customer_acct_num",
        "first_name",
        "last_name",
        "customer_address",
        "customer_city",
        "customer_state_province",
        "customer_postal_code",
        "customer_country",
        "birthdate",
        "marital_status",
        "yearly_income",
        "gender",
        "total_children",
        "num_children_at_home",
        "education",
        "acct_open_date",
        "member_card",
        "occupation",
        "homeowner",
        "email",
        "phone",
        "effective_from",
        "effective_to",
        "is_current",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_sales
# MAGIC Every product line sold, from a store receipt or from an online order event. Sources: `silver.transactions` and `silver.online_orders`.
# MAGIC
# MAGIC **Grain:** one row per product line. `sales_key = xxhash64(channel, txn_id or event_id)`.
# MAGIC
# MAGIC | Measure | Definition |
# MAGIC |---|---|
# MAGIC | `gross_sales` | quantity x unit price |
# MAGIC | `discount_amount` | store: the best promotion that applies, as a percent of gross sales. Online: the discount of the order, signed like the quantity |
# MAGIC | `net_sales` | gross sales minus discount |
# MAGIC | `cost_amount` | quantity x unit cost |
# MAGIC | `profit` | net sales minus cost |
# MAGIC
# MAGIC Margin and growth are ratios, so they are calculated after aggregation (`agg_sales_monthly_*`), never per row.
# MAGIC
# MAGIC **Store lines:** price, cost and brand come from the product version valid on the sale date. A promotion applies when its version is valid on that date, the date is between its start and end date, the brand matches, and its region is empty or the region of the store. When several apply, the highest discount wins (the lowest `promotion_id` on a tie).
# MAGIC
# MAGIC **Online lines:** the price is the one in the order. An `ORDER_CANCELLED` event is the same line with a negative quantity, so it reduces every total. `sale_type` tells the two apart.

# COMMAND ----------

def best_promotion(lines, promotions):
    """The promotion with the highest discount for each store line. `lines` needs txn_id, transaction_date, brand, sales_region."""
    p = promotions.select(
        "promotion_key",
        "discount_pct",
        F.col("promotion_id").alias("p_id"),
        F.col("product_brand").alias("p_brand"),
        F.col("sales_region").alias("p_region"),
        F.col("start_date").alias("p_start"),
        F.col("end_date").alias("p_end"),
        F.col("effective_from").alias("p_from"),
        F.col("effective_to").alias("p_to"),
    )
    applies = (
        (F.col("brand") == F.col("p_brand"))
        & F.col("transaction_date").between(F.col("p_start"), F.col("p_end"))
        & (F.col("transaction_date") >= F.col("p_from"))
        & (F.col("transaction_date") < F.col("p_to"))
        & (F.col("p_region").isNull() | (F.col("p_region") == F.col("sales_region")))
    )
    best_first = Window.partitionBy("txn_id").orderBy(F.col("discount_pct").desc(), F.col("p_id"))
    return (
        lines.select("txn_id", "transaction_date", "brand", "sales_region")
        .join(p, applies)
        .withColumn("rn", F.row_number().over(best_first))
        .where("rn = 1")
        .select("txn_id", "promotion_key", "discount_pct")
    )

# COMMAND ----------

@dlt.table(
    name="fact_sales",
    comment=(
        "Purpose: unified store and online sales with gross, discount, net, cost and profit. "
        "Grain: one row per product line sold, from a store receipt or an online order event. "
        "Key: sales_key = xxhash64(channel, txn_id or event_id). "
        "Source: silver.transactions, silver.online_orders and the dimensions. "
        "Owner: Gold team. "
        "Quality: net_sales = gross_sales - discount_amount and profit = net_sales - cost_amount, checked in gold_tests.py. "
        "ORDER_CANCELLED lines have a negative quantity and negative measures. cost_amount and profit are FINANCIAL."
    ),
    table_properties=GOLD,
)
def fact_sales():
    products, stores = dlt.read("dim_product"), dlt.read("dim_store")
    regions, customers = dlt.read("dim_region"), dlt.read("dim_customer")

    # Store lines
    t = as_of(
        spark.read.table(f"{SILVER}.transactions"), "transaction_date", products, "product_id",
        product_key="product_key", unit_price="retail_price", unit_cost="unit_cost", brand="product_brand",
    )
    t = with_store_region(t, "transaction_date", stores, regions)
    t = as_of(t, "transaction_date", customers, "customer_id", customer_key="customer_key")
    t = t.join(best_promotion(t, dlt.read("dim_promotion")), "txn_id", "left")
    store_lines = t.selectExpr(
        "xxhash64('STORE', txn_id) AS sales_key",
        "'STORE' AS sales_channel",
        "'SALE' AS sale_type",
        "CAST(date_format(transaction_date, 'yyyyMMdd') AS INT) AS date_key",
        "CAST(transaction_date AS TIMESTAMP) AS sale_ts",
        "customer_key",
        "product_key",
        "store_key",
        "region_key",
        "promotion_key",
        "txn_id",
        "CAST(NULL AS STRING) AS order_id",
        "CAST(NULL AS STRING) AS event_id",
        "quantity",
        "unit_price",
        "unit_cost",
        "CAST(quantity * unit_price AS DECIMAL(18,2)) AS gross_sales",
        "CAST(coalesce(quantity * unit_price * discount_pct / 100, 0) AS DECIMAL(18,2)) AS discount_amount",
        "CAST(quantity * unit_cost AS DECIMAL(18,2)) AS cost_amount",
    )

    # Online lines: a cancellation is the same line with a negative quantity
    o = as_of(
        spark.read.table(f"{SILVER}.online_orders"), "event_date", products, "product_id",
        product_key="product_key", unit_cost="unit_cost",
    )
    o = with_store_region(o, "event_date", stores, regions)
    o = as_of(o, "event_date", customers, "customer_id", customer_key="customer_key")
    o = o.withColumn("sign", F.expr("CASE WHEN event_type = 'ORDER_CANCELLED' THEN -1 ELSE 1 END"))
    o = o.withColumn("quantity", F.col("quantity") * F.col("sign"))
    online_lines = o.selectExpr(
        "xxhash64('ONLINE', event_id) AS sales_key",
        "'ONLINE' AS sales_channel",
        "event_type AS sale_type",
        "CAST(date_format(event_date, 'yyyyMMdd') AS INT) AS date_key",
        "event_timestamp AS sale_ts",
        "customer_key",
        "product_key",
        "store_key",
        "region_key",
        "CAST(NULL AS BIGINT) AS promotion_key",
        "CAST(NULL AS STRING) AS txn_id",
        "order_id",
        "event_id",
        "quantity",
        "unit_price",
        "unit_cost",
        "CAST(quantity * unit_price AS DECIMAL(18,2)) AS gross_sales",
        "CAST(coalesce(discount_amount, 0) * sign AS DECIMAL(18,2)) AS discount_amount",
        "CAST(quantity * unit_cost AS DECIMAL(18,2)) AS cost_amount",
    )

    return store_lines.unionByName(online_lines).selectExpr(
        "*",
        "CAST(gross_sales - discount_amount AS DECIMAL(18,2)) AS net_sales",
        "CAST(gross_sales - discount_amount - cost_amount AS DECIMAL(18,2)) AS profit",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_returns
# MAGIC Returned items by store and day. Source: `silver.returns`.
# MAGIC
# MAGIC **Grain:** one row per return line. `return_key = xxhash64(return_id)`. A return has no customer.
# MAGIC
# MAGIC `return_value` is quantity x retail price and `return_cost` is quantity x unit cost, both from the product version valid on the return date.

# COMMAND ----------

@dlt.table(
    name="fact_returns",
    comment=(
        "Purpose: returned items with their retail value and cost. "
        "Grain: one row per return line. Key: return_key = xxhash64(return_id). "
        "Source: silver.returns and the dimensions. "
        "Owner: Gold team. "
        "Quality: return_key is unique and quantity > 0, checked in gold_tests.py. "
        "Returns have no customer. return_cost is FINANCIAL."
    ),
    table_properties=GOLD,
)
def fact_returns():
    r = as_of(
        spark.read.table(f"{SILVER}.returns"), "return_date", dlt.read("dim_product"), "product_id",
        product_key="product_key", price="retail_price", cost="unit_cost",
    )
    r = with_store_region(r, "return_date", dlt.read("dim_store"), dlt.read("dim_region"))
    return r.selectExpr(
        "xxhash64(return_id) AS return_key",
        "CAST(date_format(return_date, 'yyyyMMdd') AS INT) AS date_key",
        "product_key",
        "store_key",
        "region_key",
        "quantity",
        "return_reason",
        "CAST(quantity * price AS DECIMAL(18,2)) AS return_value",
        "CAST(quantity * cost AS DECIMAL(18,2)) AS return_cost",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business tables: sales
# MAGIC `sales_sliced` is a helper view (not published): `fact_sales` with `year`, `year_month`, `product_category` and `sales_region` taken from the dimensions.
# MAGIC
# MAGIC | Table | Grain | Used for |
# MAGIC |---|---|---|
# MAGIC | `agg_sales_monthly_region` | month, region, channel | Revenue, profit, margin and growth by region |
# MAGIC | `agg_sales_monthly_category` | month, category, channel | Profit by product category |
# MAGIC | `agg_sales_daily_store` | day, store | Daily store performance |
# MAGIC | `agg_product_sales` | product, year | Top products. `rank_in_year` 1 = highest net sales |
# MAGIC | `agg_store_sales` | store, year | Top stores. `rank_in_year` 1 = highest net sales |
# MAGIC
# MAGIC **Margin %** = profit / net sales, empty when net sales is 0. **Growth %** = net sales against the previous calendar month of the same region (or category) and channel, empty when that month has no sales. `sales_region` is kept on the store tables so the regional row filter can apply.

# COMMAND ----------

def sliced(fact):
    """Adds year, year_month, product_category and sales_region to a fact through its date, product and region keys."""
    return (
        fact
        .join(dlt.read("dim_date").select("date_key", "year", "year_month"), "date_key", "left")
        .join(dlt.read("dim_product").select("product_key", "product_category"), "product_key", "left")
        .join(dlt.read("dim_region").select("region_key", "sales_region"), "region_key", "left")
    )


@dlt.view(name="sales_sliced", comment="fact_sales with year, month, category and region. Not published.")
def sales_sliced():
    return sliced(dlt.read("fact_sales"))


def monthly(slice_col):
    """Month x slice x channel with margin_pct and growth_pct."""
    previous_month = Window.partitionBy(slice_col, "sales_channel").orderBy("month_no").rangeBetween(-1, -1)
    return (
        dlt.read("sales_sliced")
        .groupBy("year_month", slice_col, "sales_channel")
        .agg(F.sum("quantity").alias("quantity"), *[total(c) for c in ["gross_sales", "discount_amount", "net_sales", "cost_amount", "profit"]])
        .withColumn("month_no", F.expr("CAST(substr(year_month, 1, 4) AS INT) * 12 + CAST(substr(year_month, 6, 2) AS INT)"))
        .withColumn("previous_net_sales", F.max("net_sales").over(previous_month))
        .selectExpr(
            "year_month", slice_col, "sales_channel", "quantity",
            "gross_sales", "discount_amount", "net_sales", "cost_amount", "profit",
            "CAST(try_divide(profit, net_sales) AS DECIMAL(10,4)) AS margin_pct",
            "CAST(try_divide(net_sales - previous_net_sales, previous_net_sales) AS DECIMAL(10,4)) AS growth_pct",
        )
    )


def ranked(key_col, *extra):
    """Quantity, net sales and profit per key and year, with rank_in_year by net sales."""
    best_first = Window.partitionBy("year").orderBy(F.col("net_sales").desc())
    return (
        dlt.read("sales_sliced")
        .groupBy(key_col, "year", *extra)
        .agg(F.sum("quantity").alias("quantity"), total("net_sales"), total("profit"))
        .withColumn("rank_in_year", F.rank().over(best_first))
    )

# COMMAND ----------

@dlt.table(
    name="agg_sales_monthly_region",
    comment=(
        "Purpose: revenue, profit, margin and growth by region. "
        "Grain: year_month, sales_region, sales_channel. "
        "Source: gold.fact_sales. "
        "Owner: Gold team. "
        "Quality: totals equal fact_sales, checked in gold_tests.py. "
        "Growth compares with the previous month of the same region and channel."
    ),
    table_properties=GOLD,
)
def agg_sales_monthly_region():
    return monthly("sales_region")


@dlt.table(
    name="agg_sales_monthly_category",
    comment=(
        "Purpose: profit by product category. "
        "Grain: year_month, product_category, sales_channel. "
        "Source: gold.fact_sales. "
        "Owner: Gold team. "
        "Quality: totals equal fact_sales, checked in gold_tests.py."
    ),
    table_properties=GOLD,
)
def agg_sales_monthly_category():
    return monthly("product_category")


@dlt.table(
    name="agg_sales_daily_store",
    comment=(
        "Purpose: daily store performance. "
        "Grain: date_key, store_key. "
        "Source: gold.fact_sales. "
        "Owner: Gold team. "
        "Quality: totals equal fact_sales, checked in gold_tests.py. "
        "sales_region is kept for the regional row filter."
    ),
    table_properties=GOLD,
)
def agg_sales_daily_store():
    return (
        dlt.read("sales_sliced")
        .groupBy("date_key", "store_key", "sales_region")
        .agg(F.sum("quantity").alias("quantity"), total("net_sales"), total("profit"))
    )


@dlt.table(
    name="agg_product_sales",
    comment=(
        "Purpose: top products per year. "
        "Grain: product_key, year. "
        "Source: gold.fact_sales. "
        "Owner: Gold team. "
        "Quality: totals equal fact_sales, checked in gold_tests.py. "
        "rank_in_year 1 = highest net sales."
    ),
    table_properties=GOLD,
)
def agg_product_sales():
    return ranked("product_key")


@dlt.table(
    name="agg_store_sales",
    comment=(
        "Purpose: top stores per year. "
        "Grain: store_key, year. "
        "Source: gold.fact_sales. "
        "Owner: Gold team. "
        "Quality: totals equal fact_sales, checked in gold_tests.py. "
        "rank_in_year 1 = highest net sales. sales_region is kept for the regional row filter."
    ),
    table_properties=GOLD,
)
def agg_store_sales():
    return ranked("store_key", "sales_region")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business tables: returns
# MAGIC | Table | Grain | Used for |
# MAGIC |---|---|---|
# MAGIC | `agg_returns_monthly` | month, region, category | Return rate and return value against sales of the same month, region and category |
# MAGIC | `agg_returns_by_reason` | month, reason, category | Why items come back |
# MAGIC
# MAGIC **Return Rate %** = returned units / sold units. **Return Value %** = return value / net sales. Both are empty when there are no sales in that month, region and category.

# COMMAND ----------

@dlt.table(
    name="agg_returns_monthly",
    comment=(
        "Purpose: return rate and return value against sales. "
        "Grain: year_month, sales_region, product_category. "
        "Source: gold.fact_returns and gold.fact_sales. "
        "Owner: Gold team. "
        "Quality: return_qty equals fact_returns and sold_qty equals fact_sales, checked in gold_tests.py. "
        "return_rate_pct = return_qty / sold_qty. return_value_pct = return_value / net_sales."
    ),
    table_properties=GOLD,
)
def agg_returns_monthly():
    keys = ["year_month", "sales_region", "product_category"]
    returned = sliced(dlt.read("fact_returns")).groupBy(*keys).agg(F.sum("quantity").alias("return_qty"), total("return_value"))
    sold = dlt.read("sales_sliced").groupBy(*keys).agg(F.sum("quantity").alias("sold_qty"), total("net_sales"))
    return returned.join(sold, keys, "full").selectExpr(
        *keys,
        "coalesce(return_qty, 0) AS return_qty",
        "coalesce(return_value, 0) AS return_value",
        "coalesce(sold_qty, 0) AS sold_qty",
        "CAST(try_divide(coalesce(return_qty, 0), sold_qty) AS DECIMAL(10,4)) AS return_rate_pct",
        "CAST(try_divide(coalesce(return_value, 0), net_sales) AS DECIMAL(10,4)) AS return_value_pct",
    )


@dlt.table(
    name="agg_returns_by_reason",
    comment=(
        "Purpose: returns by reason and category. "
        "Grain: year_month, return_reason, product_category. "
        "Source: gold.fact_returns. "
        "Owner: Gold team. "
        "Quality: totals equal fact_returns."
    ),
    table_properties=GOLD,
)
def agg_returns_by_reason():
    return (
        sliced(dlt.read("fact_returns"))
        .groupBy("year_month", "return_reason", "product_category")
        .agg(F.sum("quantity").alias("return_qty"), total("return_value"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business tables: customers
# MAGIC `customer_stats` is a helper view (not published): lifetime sales and purchases of every current customer, over all versions of that customer.
# MAGIC
# MAGIC **Basket:** one customer on one day for a store sale (the source has no receipt id), one `order_id` for an online order. A cancellation reduces net sales but is not a purchase. **Average Basket** = lifetime net sales / baskets.
# MAGIC
# MAGIC | Table | Grain | Used for |
# MAGIC |---|---|---|
# MAGIC | `agg_customer_summary` | one row per customer (current version) | Lifetime value, repeat behavior |
# MAGIC | `agg_loyalty_mix` | member card | Customers and sales by loyalty card |
# MAGIC
# MAGIC A customer with no purchase has 0 sales and 0 baskets.

# COMMAND ----------

@dlt.view(name="customer_stats", comment="Lifetime sales and baskets per current customer. Not published.")
def customer_stats():
    customers = dlt.read("dim_customer")
    sales = dlt.read("fact_sales").join(customers.select("customer_key", "customer_id"), "customer_key")
    bought = F.col("sale_type") != "ORDER_CANCELLED"
    basket = F.when(F.col("sales_channel") == "STORE", F.concat(F.lit("S-"), F.col("date_key").cast("string"))).otherwise(F.concat(F.lit("O-"), F.col("order_id")))
    day = F.to_date("sale_ts")
    per_customer = sales.groupBy("customer_id").agg(
        total("net_sales").alias("lifetime_net_sales"),
        F.countDistinct(F.when(bought, basket)).alias("baskets"),
        F.countDistinct(F.when(bought, day)).alias("purchase_days"),
        F.min(F.when(bought, day)).alias("first_purchase_date"),
        F.max(F.when(bought, day)).alias("last_purchase_date"),
    )
    return (
        customers.where("is_current").select("customer_id", "member_card")
        .join(per_customer, "customer_id", "left")
        .selectExpr(
            "customer_id",
            "member_card",
            "CAST(coalesce(lifetime_net_sales, 0) AS DECIMAL(18,2)) AS lifetime_net_sales",
            "coalesce(baskets, 0) AS baskets",
            "coalesce(purchase_days, 0) AS purchase_days",
            "first_purchase_date",
            "last_purchase_date",
        )
    )


@dlt.table(
    name="agg_customer_summary",
    comment=(
        "Purpose: purchase behavior per customer. "
        "Grain: one row per customer_id (current version). "
        "Source: gold.fact_sales and gold.dim_customer. "
        "Owner: Gold team. "
        "Quality: lifetime_net_sales equals the customer-attributed net_sales of fact_sales, checked in gold_tests.py."
    ),
    table_properties=GOLD,
)
def agg_customer_summary():
    return dlt.read("customer_stats").selectExpr(
        "customer_id",
        "member_card",
        "first_purchase_date",
        "last_purchase_date",
        "purchase_days",
        "lifetime_net_sales",
        "CAST(try_divide(lifetime_net_sales, baskets) AS DECIMAL(18,2)) AS avg_basket_value",
        "purchase_days > 1 AS is_repeat_customer",
    )


@dlt.table(
    name="agg_loyalty_mix",
    comment=(
        "Purpose: customers and sales by loyalty card. "
        "Grain: member_card. "
        "Source: gold.fact_sales and gold.dim_customer. "
        "Owner: Gold team. "
        "Quality: same source as agg_customer_summary."
    ),
    table_properties=GOLD,
)
def agg_loyalty_mix():
    return (
        dlt.read("customer_stats")
        .groupBy(F.expr("coalesce(member_card, 'UNKNOWN')").alias("member_card"))
        .agg(
            F.count("*").alias("customers"),
            total("lifetime_net_sales").alias("net_sales"),
            F.sum("baskets").alias("baskets"),
        )
        .selectExpr(
            "member_card",
            "customers",
            "net_sales",
            "CAST(try_divide(net_sales, baskets) AS DECIMAL(18,2)) AS avg_basket_value",
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## metric_definitions
# MAGIC The one business definition of every KPI. The dashboards show this table and `gold_tests.py` checks the numbers against it, so a metric has one meaning everywhere.

# COMMAND ----------

METRICS = [
    ("Gross Sales", "Value of goods sold before discounts. Cancellations count negative.", "SUM(quantity * unit_price)", "any", "gold.fact_sales"),
    ("Discount", "Promotion discount (store) or order discount (online), signed like the quantity.", "SUM(discount_amount)", "any", "gold.fact_sales"),
    ("Net Sales", "Revenue after discounts.", "Gross Sales - Discount", "any", "gold.fact_sales"),
    ("Cost", "Product cost of the units sold, at the unit cost valid on the sale date.", "SUM(quantity * unit_cost)", "any", "gold.fact_sales"),
    ("Profit", "Net sales minus cost.", "Net Sales - Cost", "any", "gold.fact_sales"),
    ("Margin %", "Share of net sales kept as profit. Empty when net sales is 0.", "Profit / Net Sales", "computed after aggregation", "gold.agg_sales_monthly_region"),
    ("Growth %", "Change in net sales against the previous month of the same slice.", "(Net Sales - previous Net Sales) / previous Net Sales", "month", "gold.agg_sales_monthly_region"),
    ("Return Rate %", "Returned units as a share of sold units, same period and slice.", "SUM(return quantity) / SUM(sold quantity)", "month, region, category", "gold.agg_returns_monthly"),
    ("Return Value", "Retail value of returned units.", "SUM(return quantity * retail_price)", "any", "gold.fact_returns"),
    ("Average Basket", "Net sales per basket: (customer, day) for store sales, order_id for online.", "Net Sales / baskets", "customer or member card", "gold.agg_customer_summary"),
    ("Active Customers", "Distinct customers with an order event in the minute.", "COUNT(DISTINCT customer)", "minute", "gold.agg_orders_per_minute"),
    ("Orders per Minute", "Distinct orders with an ORDER_PLACED event in the minute.", "COUNT(DISTINCT order_id) WHERE ORDER_PLACED", "minute", "gold.agg_orders_per_minute"),
    ("Revenue per Minute", "Placed order amount minus cancelled order amount in the minute.", "SUM(placed order_amount) - SUM(cancelled order_amount)", "minute", "gold.agg_orders_per_minute"),
]


@dlt.table(
    name="metric_definitions",
    comment=(
        "Purpose: the one business definition of every KPI. "
        "Grain: one row per metric. "
        "Source: the METRICS list in gold_batch.py. "
        "Owner: Gold team."
    ),
    table_properties=GOLD,
)
def metric_definitions():
    rows = [(name, definition, formula, grain, "Gold team", source) for name, definition, formula, grain, source in METRICS]
    return spark.createDataFrame(
        rows,
        "metric_name string, business_definition string, formula string, grain string, owner string, source_table string",
    )
