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


# ----------------------------------------------------------------------------- fact_sales
def test_fact_sales_has_one_row_per_store_line_and_online_event(gold):
    assert gold["fact_sales"].count() == 7 + 3
    assert gold["fact_sales"].select("sales_key").distinct().count() == 10


def test_store_promotion_rules(gold):
    s = rows_by(gold["fact_sales"].where("sales_channel = 'STORE'"), "txn_id")
    promo_key = gold["dim_promotion"].where("promotion_id = 1").first().promotion_key
    assert (s["t1"].gross_sales, s["t1"].discount_amount, s["t1"].net_sales, s["t1"].cost_amount, s["t1"].profit) == \
           (D("6.00"), D("0.60"), D("5.40"), D("3.00"), D("2.40"))
    assert s["t1"].promotion_key == promo_key
    assert s["t3"].promotion_key is None and s["t3"].discount_amount == D("0.00")   # other region
    assert s["t4"].promotion_key is None                                             # after the end date
    assert s["t7"].discount_amount == D("0.20")                                      # on the end date


def test_best_promotion_takes_the_highest_discount(spark, gold):
    promos = spark.createDataFrame(
        [(1, "Alpha 10% NW", "PERCENT_OFF", D("10.00"), d("1997-01-01"), d("1997-01-31"), "Alpha", "North West"),
         (2, "Alpha 20% all", "PERCENT_OFF", D("20.00"), d("1997-01-01"), d("1997-01-31"), "Alpha", None),
         (3, "Beta 50%", "PERCENT_OFF", D("50.00"), d("1997-01-01"), d("1997-01-31"), "Beta", None)],
        "promotion_id int, promotion_name string, promotion_type string, discount_pct decimal(5,2), start_date date, "
        "end_date date, product_brand string, sales_region string")
    lines = spark.createDataFrame([("x", d("1997-01-05"), "Alpha", "North West")],
                                  "_line_id string, _date date, _brand string, _region string")
    best = T.best_promotion(lines, T.dim_promotion(promos)).collect()
    assert len(best) == 1 and best[0].discount_pct == D("20.00")


def test_cancellation_is_negative(gold):
    o = rows_by(gold["fact_sales"].where("sales_channel = 'ONLINE'"), "event_id")
    assert (o["e3"].sale_type, o["e3"].quantity, o["e3"].gross_sales, o["e3"].net_sales, o["e3"].profit) == \
           ("ORDER_CANCELLED", -1, D("-5.00"), D("-5.00"), D("-2.00"))
    assert (o["e1"].discount_amount, o["e1"].net_sales, o["e1"].profit) == (D("1.00"), D("19.00"), D("11.00"))


def test_measure_totals(gold):
    f = gold["fact_sales"]
    assert [total(f, c) for c in T.MONEY_MEASURES] == [D("67.00"), D("1.80"), D("65.20"), D("32.00"), D("33.20")]
    assert total(f, "net_sales", "sales_channel = 'STORE'") == D("46.20")
    assert total(f, "net_sales", "sales_channel = 'ONLINE'") == D("19.00")


def test_row_identities(gold):
    f = gold["fact_sales"]
    assert f.where("net_sales <> gross_sales - discount_amount OR profit <> net_sales - cost_amount").count() == 0


def test_sales_join_the_customer_version_valid_on_the_sale_date(gold):
    c = {x.customer_city: x.customer_key for x in gold["dim_customer"].where("customer_id = 1").collect()}
    f = gold["fact_sales"]
    assert f.where("txn_id = 't1'").first().customer_key == c["Seattle"]      # 1997 sale: original city
    assert f.where("event_id = 'e1'").first().customer_key == c["Portland"]   # October 2026 order: latest city
    assert f.where("customer_key = -1").count() == 0


# ----------------------------------------------------------------------------- other facts
def test_fact_returns_values(gold):
    r = gold["fact_returns"].orderBy("date_key").collect()
    assert [(x.quantity, x.return_value, x.return_cost) for x in r] == [(1, D("2.00"), D("1.00")), (1, D("5.00"), D("3.00"))]


def test_fact_online_orders(gold):
    o = rows_by(gold["fact_online_orders"], "event_id")
    assert o["e3"].is_cancelled and not o["e1"].is_cancelled
    assert o["e1"].event_minute == ts("2026-10-17 10:00:00")


# ----------------------------------------------------------------------------- business tables
def test_monthly_region_margin_and_growth(gold):
    a = gold["agg_sales_monthly_region"].where("sales_region = 'North West' AND sales_channel = 'STORE'")
    m = rows_by(a, "year_month")
    assert (m["1997-01"].net_sales, m["1997-01"].profit, m["1997-01"].margin_pct) == (D("22.20"), D("11.20"), D("0.5045"))
    assert m["1997-01"].growth_pct is None
    assert (m["1997-02"].net_sales, m["1997-02"].growth_pct) == (D("10.00"), D("-0.5495"))


def test_aggregates_tie_out_to_the_fact(gold):
    assert total(gold["agg_sales_monthly_region"], "net_sales") == total(gold["fact_sales"], "net_sales")
    assert total(gold["agg_returns_monthly"], "return_qty") == total(gold["fact_returns"], "quantity")
    assert total(gold["agg_returns_monthly"], "sold_qty") == total(gold["fact_sales"], "quantity")
    assert total(gold["agg_customer_summary"], "lifetime_net_sales") == D("65.20")


def test_returns_monthly_rate(gold):
    r = gold["agg_returns_monthly"].where(
        "year_month = '1997-01' AND sales_region = 'North West' AND product_category = 'Snacks'").first()
    assert (r.return_qty, r.sold_qty, r.return_rate_pct, r.return_value, r.return_value_pct) == \
           (1, 5, D("0.2000"), D("2.00"), D("0.1163"))


def test_customer_summary(gold):
    c = rows_by(gold["agg_customer_summary"], "customer_id")
    assert (c[1].lifetime_net_sales, c[1].purchase_days, c[1].avg_basket_value, c[1].is_repeat_customer) == \
           (D("29.40"), 2, D("14.70"), True)
    assert (c[1].first_purchase_date, c[1].last_purchase_date) == (d("1997-01-05"), d("2026-10-17"))
    assert (c[2].lifetime_net_sales, c[2].purchase_days, c[2].avg_basket_value) == (D("14.00"), 3, D("4.67"))
    assert (c[3].lifetime_net_sales, c[3].purchase_days, c[3].avg_basket_value) == (D("21.80"), 2, D("10.90"))


def test_loyalty_mix(gold):
    m = rows_by(gold["agg_loyalty_mix"], "member_card")
    assert (m["Bronze"].customers, m["Bronze"].net_sales, m["Bronze"].avg_basket_value) == (2, D("35.80"), D("7.16"))
    assert (m["Golden"].customers, m["Golden"].net_sales, m["Golden"].avg_basket_value) == (1, D("29.40"), D("14.70"))


def test_orders_per_minute(gold):
    m = rows_by(gold["agg_orders_per_minute"], "event_minute")
    first, later = m[ts("2026-10-17 10:00:00")], m[ts("2026-10-17 10:05:00")]
    assert (first.orders_placed, first.order_lines, first.orders_cancelled, first.revenue, first.active_customers) == \
           (2, 2, 0, D("24.00"), 2)
    assert (later.orders_placed, later.orders_cancelled, later.revenue, later.active_customers) == (0, 1, D("-5.00"), 1)
    assert first.latest_event_ts == ts("2026-10-17 10:00:40")


def test_payment_mix(gold):
    p = {(r.event_minute, r.payment_method): (r.orders, r.revenue) for r in gold["agg_payment_mix_minute"].collect()}
    minute = ts("2026-10-17 10:00:00")
    assert p[(minute, "CARD")] == (1, D("19.00"))
    assert p[(minute, "PAYPAL")] == (1, D("5.00"))
    assert p[(minute + dt.timedelta(minutes=5), "PAYPAL")] == (0, D("-5.00"))


def test_metric_definitions_cover_the_plan(spark):
    names = {r.metric_name for r in T.metric_definitions(spark).collect()}
    assert {"Gross Sales", "Net Sales", "Profit", "Margin %", "Return Rate %", "Orders per Minute"} <= names
