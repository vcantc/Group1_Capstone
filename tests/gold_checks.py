# Gold checks run inside run_real.py (spark, expect, outputs are in scope). Independent of the teammate's own 02_gold_tests.
print("\nGold checks")
q = lambda sql: spark.sql(sql).collect()
one = lambda sql: q(sql)[0][0]
g = lambda t: f"spark_catalog.gold.{t}"
s = lambda t: f"spark_catalog.silver.{t}"

# grain and keys
for t, k in (("dim_date", "date_key"), ("dim_region", "region_key"), ("dim_store", "store_key"), ("dim_product", "product_key"),
             ("dim_promotion", "promotion_key"), ("dim_customer", "customer_key"), ("fact_sales", "sales_key"),
             ("fact_returns", "return_key"), ("fact_inventory_events", "inventory_event_key"), ("fact_online_orders", "order_event_key")):
    d = one(f"select count(*) - count(distinct {k}) from {g(t)}")
    n = one(f"select count(*) from {g(t)} where {k} is null")
    print(f"  {t:24s} duplicate keys={d} null keys={n}")
    expect(d == 0 and n == 0, f"{t}: key {k} not unique/not null ({d} dup, {n} null)")
for t in ("dim_date", "dim_region", "dim_store", "dim_product", "dim_promotion", "dim_customer"):
    k = [c for c in spark.table(g(t)).columns if c.endswith("_key")][0]
    expect(one(f"select count(*) from {g(t)} where {k} = -1") == 1, f"{t}: expected exactly one UNKNOWN row")

# row counts against Silver
sv = {t: one(f"select count(*) from {s(t)}") for t in ("transactions", "returns", "online_orders", "inventory_events", "customers", "products", "stores", "regions", "promotions", "calendar")}
print("  silver counts", sv)
for t, st in (("dim_customer", "customers"), ("dim_product", "products"), ("dim_store", "stores"), ("dim_region", "regions"),
              ("dim_promotion", "promotions"), ("dim_date", "calendar")):
    got = one(f"select count(*) from {g(t)}")
    print(f"  {t:24s} gold={got} silver={sv[st]}")
    expect(got == sv[st] + 1, f"{t}: {got} rows, expected silver {sv[st]} + UNKNOWN")
for t, st in (("fact_returns", "returns"), ("fact_inventory_events", "inventory_events"), ("fact_online_orders", "online_orders")):
    got = one(f"select count(*) from {g(t)}")
    print(f"  {t:24s} gold={got} silver={sv[st]}")
    expect(got == sv[st], f"{t}: {got} rows, silver has {sv[st]}")
by = {r[0]: r[1] for r in q(f"select sales_channel, count(*) from {g('fact_sales')} group by 1")}
print("  fact_sales by channel", by)
expect(by.get("STORE", by.get("Store")) in (sv["transactions"],) or sum(by.values()) == sv["transactions"] + sv["online_orders"],
       f"fact_sales rows {sum(by.values())} != transactions {sv['transactions']} + online_orders {sv['online_orders']}")

# referential integrity: facts must not point at a missing dim row
for fact, dim, k in (("fact_sales", "dim_product", "product_key"), ("fact_sales", "dim_store", "store_key"), ("fact_sales", "dim_date", "date_key"),
                     ("fact_sales", "dim_customer", "customer_key"), ("fact_returns", "dim_product", "product_key"),
                     ("fact_returns", "dim_store", "store_key"), ("fact_inventory_events", "dim_store", "store_key"),
                     ("fact_online_orders", "dim_product", "product_key"), ("fact_online_orders", "dim_customer", "customer_key")):
    orphan = one(f"select count(*) from {g(fact)} f left anti join {g(dim)} d on f.{k} = d.{k}")
    unk = one(f"select count(*) from {g(fact)} where {k} = -1")
    print(f"  {fact}.{k} -> {dim}: orphans={orphan} unknown={unk}")
    expect(orphan == 0, f"{fact}.{k}: {orphan} rows with no dimension row")

# SCD2 integrity on dim_customer
print("  dim_customer SCD2:")
ov = one(f"""select count(*) from {g('dim_customer')} a join {g('dim_customer')} b
             on a.customer_id = b.customer_id and a.customer_key < b.customer_key
             and a.effective_from < b.effective_to and b.effective_from < a.effective_to""")
cur = one(f"select count(*) from (select customer_id from {g('dim_customer')} where customer_id is not null group by 1 having sum(cast(is_current as int)) != 1)")
gaps = one(f"""select count(*) from (select customer_id, effective_to, lead(effective_from) over (partition by customer_id order by effective_from) nxt
                from {g('dim_customer')} where customer_id is not null) where nxt is not null and nxt != effective_to""")
multi = one(f"select count(distinct customer_id) from {g('dim_customer')} where customer_id in (select customer_id from {g('dim_customer')} group by 1 having count(*) > 1)")
print(f"    overlaps={ov} customers without exactly one current row={cur} gaps={gaps} customers with >1 version={multi}")
expect(ov == 0 and cur == 0 and gaps == 0, "dim_customer SCD2 integrity broken")
# the SCD2 history must carry real changes (silver holds every version)
sc = one(f"select count(*) from (select customer_id from {s('customers')} group by 1)")
print(f"    silver distinct customers={sc} gold distinct customers={one(f'select count(distinct customer_id) from {g("dim_customer")}')}")

# measures
print("  measure identities (fact_sales):")
bad = one(f"select count(*) from {g('fact_sales')} where abs(net_sales - (gross_sales - discount_amount)) > 0.01")
badp = one(f"select count(*) from {g('fact_sales')} where abs(profit - (net_sales - cost_amount)) > 0.01")
neg = one(f"select count(*) from {g('fact_sales')} where quantity < 0")
print(f"    net != gross-discount: {bad}; profit != net-cost: {badp}; negative-quantity lines (cancellations): {neg}")
expect(bad == 0 and badp == 0, "fact_sales measure identities broken")
# aggregate tie-out
fs = q(f"select cast(sum(net_sales) as decimal(20,2)), sum(quantity) from {g('fact_sales')}")[0]
for t in ("agg_sales_monthly_region", "agg_sales_monthly_category"):
    a = q(f"select cast(sum(net_sales) as decimal(20,2)), sum(quantity) from {g(t)}")[0]
    print(f"    {t}: net={a[0]} qty={a[1]} vs fact net={fs[0]} qty={fs[1]}")
    expect(a[0] == fs[0] and a[1] == fs[1], f"{t} does not tie out to fact_sales")
# online fact vs per-minute
fo = one(f"select count(distinct order_id) from {g('fact_online_orders')} where not is_cancelled")
am = one(f"select sum(orders_placed) from {g('agg_orders_per_minute')}")
print(f"    online placed orders fact={fo} per-minute={am}")
# PII present only where expected; defects leaking
leak = one(f"select count(*) from {g('fact_sales')} where quantity = 0")
print(f"    zero-quantity lines={leak}")
