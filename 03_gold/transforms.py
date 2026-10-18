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
