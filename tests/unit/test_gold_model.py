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

