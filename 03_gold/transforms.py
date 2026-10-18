"""Gold transformations as plain DataFrame functions (no dlt import), shared by both Gold pipelines and the unit tests.

Keys: every surrogate key is xxhash64 of the business key (plus effective_from for the customer), so a rebuild gives
the same keys. Every dimension has one UNKNOWN row with key -1, so a fact never loses a row to a missing key.
Measures are signed by quantity: an ORDER_CANCELLED line has a negative quantity and reduces every total.
Money columns are DECIMAL(18,2); ratios (margin, growth, return rate) are DECIMAL(10,4) fractions (0.25 = 25%).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType

UNKNOWN_KEY = -1
FIRST_VERSION_FROM = "1900-01-01"   # source change timestamps are in 2026, history is 1997-1998 (see gold_plan.md 3.1)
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
    """Left join to a dimension on its business key. take = {dim column: output name}; *_key outputs become -1 when
    there is no match, so the fact row is kept."""
    picked = dim.where(F.col(dim_col).isNotNull()).select(F.col(dim_col).alias("_lk_id"),
                                                          *[F.col(c).alias(f"_lk_{c}") for c in take])
    out = df.join(F.broadcast(picked), F.col(left_col) == F.col("_lk_id"), "left")
    for c, name in take.items():
        v = F.col(f"_lk_{c}")
        out = out.withColumn(name, F.coalesce(v, F.lit(UNKNOWN_KEY)) if name.endswith("_key") else v)
    return out.drop("_lk_id", *[f"_lk_{c}" for c in take])


# ----------------------------------------------------------------------------- dimensions
def dim_date(calendar):
    d = F.col("date")
    out = calendar.where(d.isNotNull()).select(
        date_key(d).alias("date_key"), d.alias("date"), F.year(d).alias("year"), F.quarter(d).alias("quarter"),
        F.month(d).alias("month"), F.date_format(d, "MMMM").alias("month_name"),
        F.date_format(d, "yyyy-MM").alias("year_month"), F.weekofyear(d).alias("week_of_year"),
        F.dayofmonth(d).alias("day_of_month"), (F.expr("weekday(`date`)") + 1).alias("day_of_week"),   # 1 = Monday
        F.date_format(d, "EEEE").alias("day_name"), F.dayofweek(d).isin(1, 7).alias("is_weekend"))
    return with_unknown(out, "date_key")


def dim_region(regions):
    out = regions.select(key("region_id").alias("region_key"), "region_id", "sales_district", "sales_region")
    return with_unknown(out, "region_key")


def dim_store(stores, regions_dim):
    s = lookup(stores, regions_dim, "region_id", "region_id", {"region_key": "region_key"})
    out = s.select(key("store_id").alias("store_key"), "store_id", "region_key", "store_name", "store_type",
                   "store_street_address", "store_city", "store_state", "store_country", "store_phone",
                   "first_opened_date", "last_remodel_date", "total_sqft", "grocery_sqft",
                   ratio("grocery_sqft", "total_sqft").alias("grocery_pct"))
    return with_unknown(out, "store_key", region_key=UNKNOWN_KEY)


def dim_product(products):
    out = products.select(key("product_id").alias("product_key"), "product_id", "product_brand", "product_name",
                          "product_sku", "product_category", F.col("product_retail_price").alias("retail_price"),
                          F.col("product_cost").alias("unit_cost"), F.col("product_weight").alias("weight"),
                          F.col("recyclable").alias("is_recyclable"), F.col("low_fat").alias("is_low_fat"))
    return with_unknown(out, "product_key")


def dim_promotion(promotions):
    out = promotions.select(key("promotion_id").alias("promotion_key"), "promotion_id", "promotion_name",
                            "promotion_type", "discount_pct", "start_date", "end_date", "product_brand", "sales_region")
    # the UNKNOWN row must never match a sale, so it keeps NULL dates and brand
    return with_unknown(out, "promotion_key", product_brand=None, sales_region=None)


# ----------------------------------------------------------------------------- customer (SCD Type 2)
CUSTOMER_COLS = ["customer_id", "customer_acct_num", "first_name", "last_name", "customer_address", "customer_city",
                 "customer_state_province", "customer_postal_code", "customer_country", "birthdate", "marital_status",
                 "yearly_income", "gender", "total_children", "num_children_at_home", "education", "acct_open_date",
                 "member_card", "occupation", "homeowner", "email", "phone"]
CUSTOMER_PII = ["first_name", "last_name", "customer_acct_num", "customer_address", "customer_postal_code",
                "birthdate", "email", "phone"]


def dim_customer(versions):
    """SCD2 rows from customer versions: CUSTOMER_COLS plus valid_from TIMESTAMP (when the version started).

    Effective dates are DATEs, so only the last version of a day is kept (an earlier one would be valid for zero
    days). The first version is valid from 1900-01-01; effective_to is the next version's start (end exclusive) or
    9999-12-31. Versions are ordered by valid_from, so a late or out-of-order change lands in the right place."""
    v = versions.where(F.col("customer_id").isNotNull()).withColumn("_day", F.to_date("valid_from"))
    last_of_day = Window.partitionBy("customer_id", "_day").orderBy(F.col("valid_from").desc())
    v = v.withColumn("_rn", F.row_number().over(last_of_day)).filter("_rn = 1")
    by_time = Window.partitionBy("customer_id").orderBy("_day")
    v = (v.withColumn("_first", F.row_number().over(by_time) == 1)
          .withColumn("_next", F.lead("_day").over(by_time)))
    v = (v.withColumn("effective_from", F.when(F.col("_first"), F.lit(FIRST_VERSION_FROM).cast("date")).otherwise(F.col("_day")))
          .withColumn("effective_to", F.coalesce(F.col("_next"), F.lit(OPEN_END).cast("date")))
          .withColumn("is_current", F.col("_next").isNull()))
    out = v.select(key("customer_id", "effective_from").alias("customer_key"), *CUSTOMER_COLS,
                   "effective_from", "effective_to", "is_current")
    return with_unknown(out, "customer_key", customer_id=None, is_current=None)


def customer_versions_from_changes(changes):
    """silver.customers_changes (one row per customer_id and last_modified) as versions for dim_customer."""
    return changes.select(*CUSTOMER_COLS, F.col("last_modified").alias("valid_from"))


def customer_versions_from_auto_cdc(history):
    """AUTO CDC SCD2 target (__START_AT / __END_AT) as versions for dim_customer."""
    return history.select(*CUSTOMER_COLS, F.col("__START_AT").alias("valid_from"))


def with_customer_key(df, customer_col, date_col, customers_dim):
    """customer_key of the version valid on date_col (effective_to exclusive); -1 when there is none."""
    c = customers_dim.where(F.col("customer_id").isNotNull()).select(
        F.col("customer_id").alias("_c_id"), F.col("customer_key").alias("_c_key"),
        F.col("effective_from").alias("_c_from"), F.col("effective_to").alias("_c_to"))
    cond = ((F.col(customer_col) == F.col("_c_id")) & (F.col(date_col) >= F.col("_c_from"))
            & (F.col(date_col) < F.col("_c_to")))
    return (df.join(F.broadcast(c), cond, "left")
              .withColumn("customer_key", F.coalesce(F.col("_c_key"), F.lit(UNKNOWN_KEY)))
              .drop("_c_id", "_c_key", "_c_from", "_c_to"))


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


def best_promotion(lines, promotions_dim):
    """Per _line_id the applicable promotion with the highest discount_pct (lowest promotion_id on a tie).

    A promotion applies when _date is within its dates, _brand is its brand and its region is NULL (all regions) or
    _region. lines needs _line_id, _date, _brand and _region."""
    p = promotions_dim.where(F.col("promotion_id").isNotNull()).select(
        F.col("promotion_key").alias("_p_key"), F.col("promotion_id").alias("_p_id"),
        F.col("discount_pct").alias("_p_pct"), F.col("start_date").alias("_p_start"), F.col("end_date").alias("_p_end"),
        F.col("product_brand").alias("_p_brand"), F.col("sales_region").alias("_p_region"))
    applies = ((F.col("_brand") == F.col("_p_brand")) & F.col("_date").between(F.col("_p_start"), F.col("_p_end"))
               & (F.col("_p_region").isNull() | (F.col("_p_region") == F.col("_region"))))
    best = Window.partitionBy("_line_id").orderBy(F.col("_p_pct").desc(), F.col("_p_id"))
    return (lines.select("_line_id", "_date", "_brand", "_region").join(F.broadcast(p), applies)
                 .withColumn("_rn", F.row_number().over(best)).filter("_rn = 1")
                 .select("_line_id", F.col("_p_key").alias("promotion_key"), F.col("_p_pct").alias("discount_pct")))


def store_sales(transactions, products_dim, stores_dim, regions_dim, customers_dim, promotions_dim):
    """silver.transactions as fact_sales rows. Price and cost are the current product values (no price history)."""
    t = lookup(transactions, products_dim, "product_id", "product_id",
               {"product_key": "product_key", "retail_price": "unit_price", "unit_cost": "unit_cost", "product_brand": "_brand"})
    t = lookup(t, stores_dim, "store_id", "store_id", {"store_key": "store_key", "region_key": "region_key"})
    t = lookup(t, regions_dim, "region_key", "region_key", {"sales_region": "_region"})
    t = with_customer_key(t, "customer_id", "transaction_date", customers_dim)
    t = t.withColumn("_line_id", F.col("txn_id")).withColumn("_date", F.col("transaction_date"))
    t = t.join(best_promotion(t, promotions_dim), "_line_id", "left")
    t = (t.withColumn("gross_sales", money(F.col("quantity") * F.col("unit_price")))
          .withColumn("discount_amount", money(F.coalesce(F.col("gross_sales") * F.col("discount_pct") / 100, F.lit(0))))
          .withColumn("cost_amount", money(F.col("quantity") * F.col("unit_cost")))
          .withColumn("sales_key", key(F.lit("STORE"), F.col("txn_id")))
          .withColumn("sales_channel", F.lit("STORE")).withColumn("sale_type", F.lit("SALE"))
          .withColumn("date_key", date_key("transaction_date"))
          .withColumn("sale_ts", F.col("transaction_date").cast("timestamp"))
          .withColumn("order_id", F.lit(None).cast("string")).withColumn("event_id", F.lit(None).cast("string")))
    return _finish_sales(t)


def _online_lines(orders, products_dim, stores_dim, customers_dim):
    """Online order events with product, store, region and customer keys (shared by fact_sales and fact_online_orders)."""
    o = lookup(orders, products_dim, "product_id", "product_id", {"product_key": "product_key", "unit_cost": "unit_cost"})
    o = lookup(o, stores_dim, "store_id", "store_id", {"store_key": "store_key", "region_key": "region_key"})
    return with_customer_key(o, "customer_id", "event_date", customers_dim)


def online_sales(orders, products_dim, stores_dim, customers_dim):
    """silver.online_orders as fact_sales rows; an ORDER_CANCELLED line is the same line with a negative quantity."""
    o = _online_lines(orders, products_dim, stores_dim, customers_dim)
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


def fact_sales(transactions, orders, products_dim, stores_dim, regions_dim, customers_dim, promotions_dim):
    """One row per product line sold, from either a store receipt or an online order event."""
    return (store_sales(transactions, products_dim, stores_dim, regions_dim, customers_dim, promotions_dim)
            .unionByName(online_sales(orders, products_dim, stores_dim, customers_dim)))


def fact_returns(returns, products_dim, stores_dim):
    r = lookup(returns, products_dim, "product_id", "product_id",
               {"product_key": "product_key", "retail_price": "_price", "unit_cost": "_cost"})
    r = lookup(r, stores_dim, "store_id", "store_id", {"store_key": "store_key", "region_key": "region_key"})
    return r.select(key("return_id").alias("return_key"), date_key("return_date").alias("date_key"), "product_key",
                    "store_key", "region_key", "quantity", "return_reason",
                    money(F.col("quantity") * F.col("_price")).alias("return_value"),
                    money(F.col("quantity") * F.col("_cost")).alias("return_cost"))


def fact_online_orders(orders, products_dim, stores_dim, customers_dim):
    """Order event lines for the real-time dashboard (quantity and amounts as sent; is_cancelled tells the sign)."""
    o = _online_lines(orders, products_dim, stores_dim, customers_dim)
    return o.select(key("event_id").alias("order_event_key"), "event_id", "order_id", "event_type",
                    (F.col("event_type") == "ORDER_CANCELLED").alias("is_cancelled"),
                    F.col("event_timestamp").alias("event_ts"), F.date_trunc("minute", "event_timestamp").alias("event_minute"),
                    date_key("event_date").alias("date_key"), "customer_key", "product_key", "store_key", "region_key",
                    "quantity", "unit_price", "discount_amount", "order_amount", "payment_method")


def fact_inventory_events(events, products_dim, stores_dim):
    e = lookup(events, products_dim, "product_id", "product_id", {"product_key": "product_key"})
    e = lookup(e, stores_dim, "store_id", "store_id", {"store_key": "store_key"})
    return e.select(key("event_id").alias("inventory_event_key"), "event_id", F.col("event_timestamp").alias("event_ts"),
                    date_key("event_date").alias("date_key"), "store_key", "product_key", "event_type",
                    "quantity_change", "reason_code")


# ----------------------------------------------------------------------------- business tables
MONEY_MEASURES = ["gross_sales", "discount_amount", "net_sales", "cost_amount", "profit"]


def _label(c):
    """A slice column for group-bys: NULL becomes 'UNKNOWN' so outer joins between slices line up."""
    return F.coalesce(F.col(c), F.lit("UNKNOWN"))


def with_slices(df, dates_dim, products_dim, regions_dim):
    """Adds year, year_month, _month (first day), sale_date, product_category and sales_region from the dimensions."""
    d = lookup(df, dates_dim, "date_key", "date_key", {"year": "year", "year_month": "year_month", "date": "sale_date"})
    d = lookup(d, products_dim, "product_key", "product_key", {"product_category": "product_category"})
    d = lookup(d, regions_dim, "region_key", "region_key", {"sales_region": "sales_region"})
    return (d.withColumn("year_month", _label("year_month")).withColumn("product_category", _label("product_category"))
             .withColumn("sales_region", _label("sales_region")).withColumn("_month", F.trunc("sale_date", "month")))


def _sales_measures():
    return [F.sum("quantity").alias("quantity"), *[money(F.sum(c)).alias(c) for c in MONEY_MEASURES]]


def agg_sales_monthly(sliced, slice_col):
    """year_month x slice_col x sales_channel: measures, margin_pct and growth_pct (net_sales vs the previous month of
    the same slice and channel; NULL when that month has no sales)."""
    keys = ["year_month", slice_col, "sales_channel"]
    a = sliced.groupBy(*keys).agg(*_sales_measures(), F.min("_month").alias("_month"))
    prev = a.select(F.col(slice_col).alias("_pv_slice"), F.col("sales_channel").alias("_pv_channel"),
                    F.add_months("_month", 1).alias("_pv_next"), F.col("net_sales").alias("_pv_net"))
    same = ((F.col(slice_col) == F.col("_pv_slice")) & (F.col("sales_channel") == F.col("_pv_channel"))
            & (F.col("_month") == F.col("_pv_next")))
    a = a.join(prev, same, "left")
    return a.select(*keys, "quantity", *MONEY_MEASURES, ratio("profit", "net_sales").alias("margin_pct"),
                    ratio(F.col("net_sales") - F.col("_pv_net"), F.col("_pv_net")).alias("growth_pct"))


def agg_sales_daily_store(sliced):
    # sales_region is carried (one per store) so the regional row filter can apply
    return sliced.groupBy("date_key", "store_key", "sales_region").agg(
        F.sum("quantity").alias("quantity"), money(F.sum("net_sales")).alias("net_sales"), money(F.sum("profit")).alias("profit"))


def agg_ranked(sliced, key_col, extra=()):
    """key_col x year with rank_in_year by net_sales (1 = highest)."""
    a = sliced.groupBy(key_col, "year", *extra).agg(
        F.sum("quantity").alias("quantity"), money(F.sum("net_sales")).alias("net_sales"), money(F.sum("profit")).alias("profit"))
    return a.withColumn("rank_in_year", F.rank().over(Window.partitionBy("year").orderBy(F.col("net_sales").desc())))


def agg_returns_monthly(returns, sliced_sales, dates_dim, products_dim, regions_dim):
    """Returns against sold units and net sales of the same month, region and category."""
    keys = ["year_month", "sales_region", "product_category"]
    r = with_slices(returns, dates_dim, products_dim, regions_dim).groupBy(*keys).agg(
        F.sum("quantity").alias("return_qty"), money(F.sum("return_value")).alias("return_value"))
    s = sliced_sales.groupBy(*keys).agg(F.sum("quantity").alias("sold_qty"), money(F.sum("net_sales")).alias("_net"))
    a = r.join(s, keys, "full").fillna(0, subset=["return_qty", "return_value", "sold_qty"])
    return a.select(*keys, "return_qty", "return_value", "sold_qty",
                    ratio("return_qty", "sold_qty").alias("return_rate_pct"),
                    ratio("return_value", "_net").alias("return_value_pct"))


def agg_returns_by_reason(returns, dates_dim, products_dim, regions_dim):
    r = with_slices(returns, dates_dim, products_dim, regions_dim)
    return r.groupBy("year_month", "return_reason", "product_category").agg(
        F.sum("quantity").alias("return_qty"), money(F.sum("return_value")).alias("return_value"))


def customer_stats(sales, customers_dim):
    """One row per current customer with lifetime sales over all their versions and the basket count.

    A basket is a (customer, day) for store rows (no receipt id in the source) and an order_id for online rows.
    Cancellations reduce net sales but are not purchases. Rows with the UNKNOWN customer are not attributed."""
    ids = customers_dim.where(F.col("customer_id").isNotNull()).select("customer_key", "customer_id")
    s = sales.join(F.broadcast(ids), "customer_key")
    bought = F.col("sale_type") != "ORDER_CANCELLED"
    basket = (F.when(F.col("sales_channel") == "STORE", F.concat(F.lit("S-"), F.col("date_key").cast("string")))
               .otherwise(F.concat(F.lit("O-"), F.col("order_id"))))
    day = F.to_date("sale_ts")
    per = s.groupBy("customer_id").agg(
        money(F.sum("net_sales")).alias("lifetime_net_sales"), F.countDistinct(F.when(bought, basket)).alias("baskets"),
        F.countDistinct(F.when(bought, day)).alias("purchase_days"),
        F.min(F.when(bought, day)).alias("first_purchase_date"), F.max(F.when(bought, day)).alias("last_purchase_date"))
    current = customers_dim.where("is_current").select("customer_id", "member_card")
    out = current.join(per, "customer_id", "left")
    return (out.withColumn("lifetime_net_sales", F.coalesce(F.col("lifetime_net_sales"), F.lit(0).cast("decimal(18,2)")))
               .withColumn("baskets", F.coalesce(F.col("baskets"), F.lit(0)))
               .withColumn("purchase_days", F.coalesce(F.col("purchase_days"), F.lit(0))))


def agg_customer_summary(stats):
    return stats.select("customer_id", "member_card", "first_purchase_date", "last_purchase_date", "purchase_days",
                        "lifetime_net_sales",
                        money(F.when(F.col("baskets") > 0, F.col("lifetime_net_sales") / F.col("baskets"))).alias("avg_basket_value"),
                        (F.col("purchase_days") > 1).alias("is_repeat_customer"))


def agg_loyalty_mix(stats):
    a = stats.groupBy(_label("member_card").alias("member_card")).agg(
        F.count("*").alias("customers"), money(F.sum("lifetime_net_sales")).alias("net_sales"),
        F.sum("baskets").alias("_baskets"))
    return a.select("member_card", "customers", "net_sales",
                    money(F.when(F.col("_baskets") > 0, F.col("net_sales") / F.col("_baskets"))).alias("avg_basket_value"))


def _minute_revenue():
    placed, cancelled = F.col("event_type") == "ORDER_PLACED", F.col("event_type") == "ORDER_CANCELLED"
    return money(F.sum(F.when(placed, F.col("order_amount")).when(cancelled, -F.col("order_amount"))))


def agg_orders_per_minute(orders_fact):
    placed, cancelled = F.col("event_type") == "ORDER_PLACED", F.col("event_type") == "ORDER_CANCELLED"
    return orders_fact.groupBy("event_minute").agg(
        F.countDistinct(F.when(placed, F.col("order_id"))).alias("orders_placed"),
        F.count(F.when(placed, F.lit(1))).alias("order_lines"),
        F.countDistinct(F.when(cancelled, F.col("order_id"))).alias("orders_cancelled"),
        _minute_revenue().alias("revenue"),
        F.countDistinct(F.when(F.col("customer_key") != UNKNOWN_KEY, F.col("customer_key"))).alias("active_customers"),
        F.max("event_ts").alias("latest_event_ts"))


def agg_payment_mix_minute(orders_fact):
    placed = F.col("event_type") == "ORDER_PLACED"
    return orders_fact.groupBy("event_minute", "payment_method").agg(
        F.countDistinct(F.when(placed, F.col("order_id"))).alias("orders"), _minute_revenue().alias("revenue"))


# ----------------------------------------------------------------------------- metric definitions (single source of truth)
METRICS = [
    ("Gross Sales", "Value of goods sold before discounts; cancellations count negative.", "SUM(quantity * unit_price)", "any", "gold.fact_sales"),
    ("Discount", "Promotion discount (store) or order discount (online), signed like quantity.", "SUM(discount_amount)", "any", "gold.fact_sales"),
    ("Net Sales", "Revenue after discounts.", "Gross Sales - Discount", "any", "gold.fact_sales"),
    ("Cost", "Product cost of the units sold, at current unit cost.", "SUM(quantity * unit_cost)", "any", "gold.fact_sales"),
    ("Profit", "Net sales minus cost.", "Net Sales - Cost", "any", "gold.fact_sales"),
    ("Margin %", "Share of net sales kept as profit; NULL when net sales is 0.", "Profit / Net Sales", "computed after aggregation", "gold.agg_sales_monthly_region"),
    ("Growth %", "Change in net sales against the previous month of the same slice.", "(Net Sales - previous Net Sales) / previous Net Sales", "month", "gold.agg_sales_monthly_region"),
    ("Return Rate %", "Returned units as a share of sold units, same period and slice.", "SUM(return quantity) / SUM(sold quantity)", "month, region, category", "gold.agg_returns_monthly"),
    ("Return Value", "Retail value of returned units.", "SUM(return quantity * retail_price)", "any", "gold.fact_returns"),
    ("Average Basket", "Net sales per basket: (customer, day) for store sales, order_id for online.", "Net Sales / baskets", "customer or member card", "gold.agg_customer_summary"),
    ("Active Customers", "Distinct customers with an order event in the window.", "COUNT(DISTINCT customer)", "minute", "gold.agg_orders_per_minute"),
    ("Orders per Minute", "Distinct orders with an ORDER_PLACED event in the minute.", "COUNT(DISTINCT order_id) WHERE ORDER_PLACED", "minute", "gold.agg_orders_per_minute"),
    ("Revenue per Minute", "Placed order amount minus cancelled order amount in the minute.", "SUM(placed order_amount) - SUM(cancelled order_amount)", "minute", "gold.agg_orders_per_minute"),
]


def metric_definitions(spark, owner="Gold team"):
    rows = [(name, definition, formula, grain, owner, source) for name, definition, formula, grain, source in METRICS]
    return spark.createDataFrame(rows, "metric_name string, business_definition string, formula string, grain string, "
                                       "owner string, source_table string")
