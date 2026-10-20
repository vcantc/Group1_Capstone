"""Unit tests for the Silver building blocks in 02_silver/rules.py (typing, rule builders, referential flag)."""
import datetime as dt

import rules as R
from pyspark.sql import functions as F


def rows(df):
    return [r.asDict() for r in df.collect()]


def test_text_trims_and_blank_becomes_null(spark):
    df = spark.createDataFrame([(" a ",), ("   ",), (None,)], "v string")
    assert [r["v"] for r in rows(df.select(R.text(df, "v").alias("v")))] == ["a", None, None]


def test_text_optional_column_missing_gives_null(spark):
    df = spark.createDataFrame([("x",)], "v string")
    assert rows(df.select(R.text(df, "absent", True).alias("a")))[0]["a"] is None


def test_convert_date_int_and_flag_turn_bad_values_into_null(spark):
    df = spark.createDataFrame([("1/31/1998", "7", "true"), ("31/31/1998", "x", "maybe"), ("2/1/1998", "8", "0")],
                               "d string, n string, f string")
    out = df.select(R.convert("d", "date").alias("d"), R.convert("n", "int").alias("n"), R.convert("f", "flag").alias("f"))
    assert [(r["d"], r["n"], r["f"]) for r in rows(out)] == [(dt.date(1998, 1, 31), 7, True), (None, None, None),
                                                              (dt.date(1998, 2, 1), 8, False)]


def test_convert_date_any_reads_iso_and_us_formats(spark):
    df = spark.createDataFrame([("1998-02-01",), ("2/1/1998",), ("junk",)], "d string")
    assert [r["d"] for r in rows(df.select(R.convert("d", "date_any").alias("d")))] == [dt.date(1998, 2, 1), dt.date(1998, 2, 1), None]


def test_typed_adds_columns_from_raw_strings(spark):
    df = spark.createDataFrame([("5", "1/2/1998")], "_raw_qty string, _raw_day string")
    r = rows(R.typed(df, {"qty": "int", "day": "date"}))[0]
    assert (r["qty"], r["day"]) == (5, dt.date(1998, 1, 2))


def test_rule_builders_make_kpi_tuples():
    assert R.complete("a") == [("quarantine", "completeness", "a", "a IS NOT NULL")]
    assert R.valid("v", "x > 0", R.WARN) == [("warn", "validity", "v", "x > 0")]
    assert R.accurate("a", "x > 0")[0][:2] == ("quarantine", "accuracy")
    assert R.consistent("c", "x > 0")[0][1] == "consistency"


def test_failed_lists_kpi_and_rule_and_null_passes(spark):
    df = spark.createDataFrame([(1, 5), (-1, 5), (None, None)], "a int, b int")
    rules = R.complete("b") + R.accurate("a_positive", "a > 0")
    out = [r["f"] for r in rows(df.select(R.failed(rules).alias("f")))]
    assert out == [[], ["accuracy:a_positive"], ["completeness:b"]]   # NULL a passes accuracy; completeness catches NULL b


def test_failed_with_no_rules_is_empty_array(spark):
    df = spark.createDataFrame([(1,)], "a int")
    assert rows(df.select(R.failed([]).alias("f")))[0]["f"] == []


def test_known_flag_marks_keys_missing_from_the_reference(spark):
    df = spark.createDataFrame([(1,), (2,), (None,)], "k int")
    ref = spark.createDataFrame([(1,), (1,)], "id int")           # duplicates in the reference must not multiply rows
    out = rows(R.known_flag(df, "k", ref, "id", "ok").orderBy(F.col("k").asc_nulls_last()))
    assert [(r["k"], r["ok"]) for r in out] == [(1, True), (2, False), (None, False)]


def test_sql_list_quotes_values():
    assert R.sql_list(["A", "B"]) == "'A', 'B'"
