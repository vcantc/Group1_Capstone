"""Known-answer tests for the Gold transformations (gold_plan.md group F). Run with: pytest tests

Hand-computed values for the fixture in conftest.py:
  store  t1 3 x Alpha 2.00 in North West during the 10% promotion: gross 6.00, discount 0.60, net 5.40, cost 3.00
         t3 Alpha in South West (promotion is North West only), t4 the day after the promotion ends: no discount
         t7 Alpha on the promotion end date: discount 0.20 (end date is inclusive)
         store totals gross 47.00, discount 0.80, net 46.20, cost 24.00, profit 22.20
  online e1 placed 19.00 (10.00 discount 1.00), e2 placed 5.00, e3 cancels e2: -5.00
         online totals gross 20.00, discount 1.00, net 19.00, cost 8.00, profit 11.00
"""
import datetime as dt
from decimal import Decimal as D

import transforms as T
from conftest import CUSTOMER_DDL, customer, d, ts


def rows_by(df, col):
    return {r[col]: r for r in df.collect()}


def total(df, col, where=None):
    df = df.where(where) if where else df
    return df.agg({col: "sum"}).first()[0]


# ----------------------------------------------------------------------------- dimensions
def test_every_dimension_has_one_unknown_row_and_unique_keys(gold):
    for name, key in [("dim_date", "date_key"), ("dim_region", "region_key"), ("dim_store", "store_key"),
                      ("dim_product", "product_key"), ("dim_promotion", "promotion_key"), ("dim_customer", "customer_key")]:
        df = gold[name]
        assert df.where(f"{key} = -1").count() == 1, name
        assert df.select(key).distinct().count() == df.count(), name


def test_dim_date_attributes(gold):
    r = gold["dim_date"].where("date_key = 19970104").first()
    assert (r.year, r.quarter, r.month, r.year_month, r.day_name, r.day_of_week, r.is_weekend) == \
           (1997, 1, 1, "1997-01", "Saturday", 6, True)


def test_dim_store_links_region_and_grocery_share(gold):
    s = rows_by(gold["dim_store"], "store_id")
    r = rows_by(gold["dim_region"], "region_id")
    assert s[10].region_key == r[1].region_key
    assert s[10].grocery_pct == D("0.6000")


def test_dim_customer_scd2_versions(gold):
    v = gold["dim_customer"].where("customer_id = 1").orderBy("effective_from").collect()
    assert [(x.customer_city, x.effective_from, x.effective_to, x.is_current) for x in v] == [
        ("Seattle", d("1900-01-01"), d("2026-10-08"), False),
        ("Portland", d("2026-10-08"), d("9999-12-31"), True)]
    current = gold["dim_customer"].where("is_current").groupBy("customer_id").count()
    assert current.where("count <> 1").count() == 0


def test_dim_customer_orders_a_late_change_and_keeps_last_version_of_a_day(spark):
    changes = spark.createDataFrame([customer(9, "A", "Normal", "2026-10-01 00:00:00"),
                                     customer(9, "C", "Normal", "2026-10-08 00:00:00"),
                                     customer(9, "B", "Normal", "2026-10-03 09:00:00"),   # arrives last, belongs in the middle
                                     customer(9, "B2", "Normal", "2026-10-03 18:00:00")],  # same day: this one wins
                                    CUSTOMER_DDL)
    v = (T.dim_customer(T.customer_versions_from_changes(changes)).where("customer_id = 9")
         .orderBy("effective_from").collect())
    assert [(x.customer_city, x.effective_from, x.effective_to) for x in v] == [
        ("A", d("1900-01-01"), d("2026-10-03")), ("B2", d("2026-10-03"), d("2026-10-08")), ("C", d("2026-10-08"), d("9999-12-31"))]
