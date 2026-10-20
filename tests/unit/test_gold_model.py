"""Known-answer tests for the Gold transformations (03_gold/model.py) on a small hand-made dataset."""
import datetime as dt
from decimal import Decimal as D

import model as T
from pyspark.sql import functions as F


def d(s):
    return dt.date.fromisoformat(s)


def ts(s):
    return dt.datetime.fromisoformat(s)


def by(df, col):
    return {r[col]: r for r in df.collect()}


def history(spark, rows):
    """AUTO CDC SCD2 output: (id, city, __START_AT, __END_AT)."""
    return spark.createDataFrame(rows, "id int, city string, __START_AT timestamp, __END_AT timestamp")


def dim(spark, rows, key_name="k"):
    return T.scd2_dim(history(spark, rows), key_name, "id", ["id", "city"])


# ----------------------------------------------------------------------------- helpers
def test_ratio_is_null_when_denominator_is_zero(spark):
    df = spark.createDataFrame([(1, 4), (1, 0)], "a int, b int")
    assert [r.r for r in df.select(T.ratio("a", "b").alias("r")).collect()] == [D("0.2500"), None]


def test_date_key_is_yyyymmdd_and_unknown_for_null(spark):
    df = spark.createDataFrame([(d("1998-03-05"),), (None,)], "x date")
    assert [r.k for r in df.select(T.date_key("x").alias("k")).collect()] == [19980305, -1]


def test_with_unknown_adds_one_row_with_key_minus_one(spark):
    out = T.with_unknown(spark.createDataFrame([(1, "a")], "k long, name string"), "k")
    assert by(out, "k")[-1].name == "UNKNOWN" and out.count() == 2


# ----------------------------------------------------------------------------- SCD2
def test_scd2_versions_have_continuous_validity(spark):
    out = dim(spark, [(1, "Seattle", ts("2026-10-01 00:00:00"), ts("2026-10-08 09:00:00")),
                      (1, "Portland", ts("2026-10-08 09:00:00"), None)])
    v = out.where("id = 1").orderBy("effective_from").collect()
    assert [(x.city, x.effective_from, x.effective_to, x.is_current) for x in v] == [
        ("Seattle", d("1900-01-01"), d("2026-10-08"), False), ("Portland", d("2026-10-08"), d("9999-12-31"), True)]


def test_scd2_drops_a_version_replaced_on_the_day_it_started(spark):
    out = dim(spark, [(1, "A", ts("2026-10-01 00:00:00"), ts("2026-10-02 08:00:00")),
                      (1, "B", ts("2026-10-02 08:00:00"), ts("2026-10-02 09:00:00")),
                      (1, "C", ts("2026-10-02 09:00:00"), None)])
    assert sorted(r.city for r in out.where("id = 1").collect()) == ["A", "C"]    # B lived and died on the same day


def test_scd2_keys_are_unique_stable_and_include_unknown(spark):
    rows = [(1, "A", ts("2026-10-01 00:00:00"), ts("2026-10-05 00:00:00")), (1, "B", ts("2026-10-05 00:00:00"), None),
            (2, "C", ts("2026-10-01 00:00:00"), None)]
    a, b = dim(spark, rows), dim(spark, rows)
    assert a.select("k").distinct().count() == a.count() == 4            # 3 versions + UNKNOWN
    assert sorted(r.k for r in a.collect()) == sorted(r.k for r in b.collect())
    assert a.where("k = -1").count() == 1


def test_scd2_ignores_rows_without_business_key(spark):
    out = dim(spark, [(None, "X", ts("2026-10-01 00:00:00"), None)])
    assert out.count() == 1                                              # only UNKNOWN


# ----------------------------------------------------------------------------- as_of and lookup
def test_as_of_picks_the_version_valid_on_the_date(spark):
    customers = dim(spark, [(1, "Seattle", ts("2026-10-01 00:00:00"), ts("2026-10-08 00:00:00")),
                            (1, "Portland", ts("2026-10-08 00:00:00"), None)], "customer_key")
    facts = spark.createDataFrame([(1, d("2026-10-07")), (1, d("2026-10-08")), (1, d("1990-01-01")), (9, d("2026-10-08"))],
                                  "id int, day date")
    out = T.as_of(facts, customers, "id", "day", {"customer_key": "customer_key", "city": "city"}).orderBy("id", "day").collect()
    assert [(r.id, r.city) for r in out] == [(1, "Seattle"), (1, "Seattle"), (1, "Portland"), (9, None)]
    assert out[-1].customer_key == -1                                    # no version: UNKNOWN key


def test_lookup_joins_on_surrogate_key_and_defaults_to_unknown(spark):
    dim_df = spark.createDataFrame([(10, "x")], "product_key long, name string")
    facts = spark.createDataFrame([(10,), (11,)], "pk long")
    out = T.lookup(facts, dim_df, "pk", "product_key", {"name": "name", "product_key": "product_key"}).orderBy("pk").collect()
    assert out[0].name == "x" and out[1].product_key == -1


# ----------------------------------------------------------------------------- facts
def silver(spark):
    s = {}
    s["products"] = spark.createDataFrame(
        [(100, "Alpha", "Chips", "S1", D("2.00"), D("1.00"), 1.0, True, False, "Snacks", ts("2026-10-01 00:00:00"))],
        "product_id int, product_brand string, product_name string, product_sku string, product_retail_price decimal(10,2), "
        "product_cost decimal(10,2), product_weight double, recyclable boolean, low_fat boolean, product_category string, "
        "last_modified timestamp")
    s["regions"] = spark.createDataFrame([(1, "Seattle", "North West")], "region_id int, sales_district string, sales_region string")
    s["stores"] = spark.createDataFrame(
        [(10, 1, "Super", "Store 10", "a", "Seattle", "WA", "USA", "1", d("1990-01-01"), d("1995-01-01"), 1000, 600)],
        "store_id int, region_id int, store_type string, store_name string, store_street_address string, store_city string, "
        "store_state string, store_country string, store_phone string, first_opened_date date, last_remodel_date date, "
        "total_sqft int, grocery_sqft int")
    s["promotions"] = spark.createDataFrame(
        [(1, "Alpha 10", "PERCENT_OFF", D("10.00"), d("1997-01-01"), d("1997-01-31"), "Alpha", "North West")],
        "promotion_id int, promotion_name string, promotion_type string, discount_pct decimal(5,2), start_date date, "
        "end_date date, product_brand string, sales_region string")
    s["customers"] = spark.createDataFrame(
        [(1, "A1", "F", "L", "x", "Seattle", "WA", "98", "USA", d("1980-01-01"), "M", "30K", "F", 1, 0, "BA", d("1995-01-01"),
          "Golden", "Pro", "Y", "a@b.c", "555", ts("2026-10-01 00:00:00"))],
        "customer_id int, customer_acct_num string, first_name string, last_name string, customer_address string, "
        "customer_city string, customer_state_province string, customer_postal_code string, customer_country string, "
        "birthdate date, marital_status string, yearly_income string, gender string, total_children int, "
        "num_children_at_home int, education string, acct_open_date date, member_card string, occupation string, "
        "homeowner string, email string, phone string, last_modified timestamp")
    return s


def gold_dims(spark, s):
    """Dimensions the way the pipeline builds them: AUTO CDC history (emulated: one open version per key) then scd2_dim."""
    out = {}
    for name, spec in T.DIMENSIONS.items():
        src = s[{"dim_region": "regions", "dim_store": "stores", "dim_product": "products",
                 "dim_promotion": "promotions", "dim_customer": "customers"}[name]]
        seq = src["last_modified"] if "last_modified" in src.columns else F.lit(ts("2026-10-01 00:00:00"))
        h = src.withColumn("__START_AT", seq).withColumn("__END_AT", F.lit(None).cast("timestamp"))
        out[name] = T.scd2_dim(h, name.replace("dim_", "") + "_key", spec["id"], spec["columns"], **spec.get("unknown", {}))
    return out


def test_store_sale_applies_promotion_and_computes_measures(spark):
    s = silver(spark)
    g = gold_dims(spark, s)
    tx = spark.createDataFrame([("t1", d("1997-01-05"), 100, 1, 10, 3), ("t2", d("1997-02-05"), 100, 1, 10, 2)],
                               "txn_id string, transaction_date date, product_id int, customer_id int, store_id int, quantity int")
    tx = tx.withColumn("checkout_type", F.lit("STORE"))
    out = by(T.store_sales(tx, g["dim_product"], g["dim_store"], g["dim_region"], g["dim_customer"], g["dim_promotion"]), "txn_id")
    assert (out["t1"].gross_sales, out["t1"].discount_amount, out["t1"].net_sales, out["t1"].cost_amount, out["t1"].profit) == \
           (D("6.00"), D("0.60"), D("5.40"), D("3.00"), D("2.40"))
    assert out["t2"].discount_amount == D("0.00") and out["t2"].promotion_key is None   # promotion has ended
    assert out["t1"].sales_channel == "STORE" and out["t1"].customer_key != -1 and out["t1"].region_key != -1


def test_cancelled_online_line_reduces_totals(spark):
    s = silver(spark)
    g = gold_dims(spark, s)
    ev = spark.createDataFrame(
        [("e1", "ORDER_PLACED", "A", ts("2026-10-17 10:00:10"), d("2026-10-17"), 1, 10, 100, 2, D("2.00"), D("0.00"), D("4.00"), "CARD"),
         ("e2", "ORDER_CANCELLED", "A", ts("2026-10-17 10:05:00"), d("2026-10-17"), 1, 10, 100, 2, D("2.00"), D("0.00"), D("4.00"), "CARD")],
        "event_id string, event_type string, order_id string, event_timestamp timestamp, event_date date, customer_id int, "
        "store_id int, product_id int, quantity int, unit_price decimal(10,2), discount_amount decimal(10,2), "
        "order_amount decimal(10,2), payment_method string")
    out = T.online_sales(ev, g["dim_product"], g["dim_store"], g["dim_region"], g["dim_customer"])
    assert out.agg(F.sum("quantity"), F.sum("net_sales"), F.sum("profit")).first() == (0, D("0.00"), D("0.00"))
    assert by(out, "event_id")["e2"].quantity == -2


def test_fact_sales_identities_hold(spark):
    s = silver(spark)
    g = gold_dims(spark, s)
    tx = spark.createDataFrame([("t1", d("1997-01-05"), 100, 1, 10, 3)],
                               "txn_id string, transaction_date date, product_id int, customer_id int, store_id int, quantity int")
    tx = tx.withColumn("checkout_type", F.lit("STORE"))
    ev = spark.createDataFrame([], "event_id string, event_type string, order_id string, event_timestamp timestamp, event_date date, "
                                   "customer_id int, store_id int, product_id int, quantity int, unit_price decimal(10,2), "
                                   "discount_amount decimal(10,2), order_amount decimal(10,2), payment_method string")
    f = T.fact_sales(tx, ev, g["dim_product"], g["dim_store"], g["dim_region"], g["dim_customer"], g["dim_promotion"])
    assert f.where("net_sales <> gross_sales - discount_amount OR profit <> net_sales - cost_amount").count() == 0


def test_fact_returns_values_at_the_price_valid_on_the_return_date(spark):
    s = silver(spark)
    g = gold_dims(spark, s)
    r = spark.createDataFrame([("r1", d("1997-01-20"), 100, 10, 2)],
                              "return_id string, return_date date, product_id int, store_id int, quantity int")
    r = r.withColumn("return_reason", F.lit("DAMAGED"))
    out = T.fact_returns(r, g["dim_product"], g["dim_store"], g["dim_region"]).first()
    assert (out.return_value, out.return_cost) == (D("4.00"), D("2.00")) and out.store_key != -1


def test_best_promotion_takes_highest_discount_and_respects_region(spark):
    s = silver(spark)
    extra = spark.createDataFrame(
        [(2, "Alpha 20", "PERCENT_OFF", D("20.00"), d("1997-01-01"), d("1997-01-31"), "Alpha", "South West")],
        s["promotions"].schema)
    s["promotions"] = s["promotions"].unionByName(extra)
    p = gold_dims(spark, s)["dim_promotion"]
    lines = spark.createDataFrame([("a", d("1997-01-05"), "Alpha", "North West"), ("b", d("1997-01-05"), "Alpha", "South West"),
                                   ("c", d("1997-03-05"), "Alpha", "North West")], "_line_id string, _date date, _brand string, _region string")
    out = by(T.best_promotion(lines, p), "_line_id")
    assert out["a"].discount_pct == D("10.00") and out["b"].discount_pct == D("20.00") and "c" not in out


# ----------------------------------------------------------------------------- aggregates
def test_monthly_growth_compares_with_the_previous_month(spark):
    sliced = spark.createDataFrame(
        [("1998-01", "NW", "STORE", d("1998-01-10"), 1, D("100.00"), D("0.00"), D("100.00"), D("60.00"), D("40.00")),
         ("1998-02", "NW", "STORE", d("1998-02-10"), 1, D("150.00"), D("0.00"), D("150.00"), D("90.00"), D("60.00"))],
        "year_month string, sales_region string, sales_channel string, sale_date date, quantity int, gross_sales decimal(18,2), "
        "discount_amount decimal(18,2), net_sales decimal(18,2), cost_amount decimal(18,2), profit decimal(18,2)"
    ).withColumn("_month", F.trunc("sale_date", "month"))
    out = by(T.agg_sales_monthly(sliced, "sales_region"), "year_month")
    assert out["1998-01"].growth_pct is None and out["1998-02"].growth_pct == D("0.5000")
    assert out["1998-02"].margin_pct == D("0.4000")
