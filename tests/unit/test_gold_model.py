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

