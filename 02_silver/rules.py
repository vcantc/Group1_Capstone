"""Shared Silver rules and helpers (used by silver_batch.py and silver_mongo.py).

Why this file exists
--------------------
Every Silver table needs each quality rule twice: once to keep good rows (an expectation) and once,
inverted, to catch bad rows for the quarantine table. Writing the rule once, here, as data guarantees
that the clean table and its quarantine table can never disagree.

A rule is a SQL boolean expression that is TRUE for a GOOD row. NULL counts as a failure.
Each rule has an action:
  warn        keep the row, record the failure in the pipeline metrics and in the _dq_flags column
  quarantine  drop the row from the clean table and write it to quarantine.<dataset>
  fail        stop the pipeline update (reserved for broken contracts with Bronze, not for bad values)

Only plain pyspark.sql functions are used here, so this file also runs in local unit tests.
"""
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Names of the Bronze tables the Silver pipelines read (schema "bronze").
# The team is renaming Bronze tables; change the right-hand side here and nothing else.
# ---------------------------------------------------------------------------
BRONZE_TABLES = {
    "transactions": "bronze_transactions",
    "returns": "bronze_returns",
    "calendar": "bronze_calendar",
    "stores": "bronze_stores",
    "regions": "bronze_regions",
    "promotions": "bronze_promotions",
    "customers": "bronze_customers",
    "products": "bronze_products",
    "online_orders": "bronze_online_orders",         # Kafka topic online_orders
    "inventory_events": "bronze_store_inventory_events",   # Kafka topic store_inventory_events
}

WARN, QUARANTINE, FAIL = "warn", "quarantine", "fail"

# Reference lists used by validity rules (business reference data, not secrets)
KNOWN_COUNTRIES = ("USA", "Canada", "Mexico")
KNOWN_MEMBER_CARDS = ("Bronze", "Silver", "Golden", "Normal")
KNOWN_RETURN_REASONS = ("DAMAGED", "EXPIRED", "QUALITY", "WRONG_ITEM", "CHANGED_MIND")
KNOWN_SALES_REGIONS = ("Canada West", "Central West", "Mexico Central", "Mexico South",
                       "Mexico West", "North West", "South West")
MAX_PLAUSIBLE_QUANTITY = 100
KNOWN_PAYMENT_METHODS = ("CARD", "PAYPAL", "GIFT_CARD", "BANK_TRANSFER")
KNOWN_ORDER_EVENTS = ("ORDER_PLACED", "ORDER_CANCELLED")
KNOWN_INVENTORY_EVENTS = ("RESTOCK", "ADJUSTMENT", "WRITE_OFF")
WATERMARK = "1 hour"             # how long Kafka duplicate keys are remembered
LATE_SECONDS = 15 * 60           # an event that reaches Kafka more than 15 minutes after its event time is "late"


def _sql_list(values):
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)


@dataclass(frozen=True)
class Rule:
    name: str
    expr: str          # SQL boolean, TRUE = good row
    action: str        # warn | quarantine | fail
    dimension: str     # completeness | validity | uniqueness | consistency | referential integrity | contract
    defect: str        # planted defect code(s) this rule is meant to catch, "" if none
    description: str


def _r(name, expr, action, dimension, defect, description):
    return Rule(name, expr, action, dimension, defect, description)


# Every dataset also gets this contract rule: Bronze lineage columns must exist.
def _contract(ds):
    return _r(f"{ds}_bronze_lineage_present", "_ingested_at IS NOT NULL", FAIL, "contract", "",
              "Bronze must provide the ingestion timestamp; without it lineage is broken, so stop the update")


RULES = {
    "transactions": [
        _contract("transactions"),
        _r("txn_date_valid", "transaction_date IS NOT NULL", QUARANTINE, "validity", "txn_bad_date",
           "transaction_date must parse as M/d/yyyy"),
        _r("txn_date_not_future", "transaction_date IS NULL OR transaction_date <= current_date()", QUARANTINE,
           "validity", "txn_future_date", "transaction_date cannot be in the future"),
        _r("txn_keys_present", "product_id IS NOT NULL AND customer_id IS NOT NULL AND store_id IS NOT NULL",
           QUARANTINE, "completeness", "txn_blank_key", "product_id, customer_id and store_id are required integers"),
        _r("txn_quantity_positive", "quantity > 0", QUARANTINE, "validity", "txn_qty_nonpositive",
           "quantity must be a positive integer"),
        _r("txn_product_known", "product_id IS NULL OR _product_known", QUARANTINE, "referential integrity",
           "txn_unknown_fk", "product_id must exist in silver.products"),
        _r("txn_store_known", "store_id IS NULL OR _store_known", QUARANTINE, "referential integrity",
           "txn_unknown_fk", "store_id must exist in silver.stores"),
        _r("txn_customer_known", "customer_id IS NULL OR _customer_known", QUARANTINE, "referential integrity",
           "txn_unknown_fk", "customer_id must exist in silver.customers_changes"),
        _r("txn_schema_contract", "NOT _renamed_column_seen", QUARANTINE, "contract", "txn_bad_schema_file",
           "rows from a file whose quantity column was renamed (qty) cannot be trusted"),
        _r("txn_not_rescued", "_rescued_data IS NULL", QUARANTINE, "validity", "txn_bad_date",
           "values that did not fit the schema were rescued by Auto Loader"),
        _r("txn_checkout_type_valid", "checkout_type IS NULL OR checkout_type IN ('STORE','SELF_CHECKOUT')", WARN,
           "validity", "", "checkout_type must be STORE or SELF_CHECKOUT when present (column exists from Sept 1998)"),
        _r("txn_quantity_plausible", f"quantity IS NULL OR quantity <= {MAX_PLAUSIBLE_QUANTITY}", WARN,
           "validity", "txn_qty_huge", f"quantity above {MAX_PLAUSIBLE_QUANTITY} is unusual for one line"),
        _r("txn_stock_not_after_sale", "stock_date IS NULL OR transaction_date IS NULL OR stock_date <= transaction_date",
           WARN, "consistency", "txn_stock_after_sale", "stock_date should not be later than transaction_date"),
    ],
    "returns": [
        _contract("returns"),
        _r("ret_date_valid", "return_date IS NOT NULL", QUARANTINE, "validity", "", "return_date must parse as M/d/yyyy"),
        _r("ret_date_not_future", "return_date IS NULL OR return_date <= current_date()", QUARANTINE, "validity", "",
           "return_date cannot be in the future"),
        _r("ret_keys_present", "product_id IS NOT NULL AND store_id IS NOT NULL", QUARANTINE, "completeness", "",
           "product_id and store_id are required integers"),
        _r("ret_quantity_positive", "quantity > 0", QUARANTINE, "validity", "ret_qty_nonpositive",
           "quantity must be a positive integer"),
        _r("ret_product_known", "product_id IS NULL OR _product_known", QUARANTINE, "referential integrity",
           "ret_unknown_fk", "product_id must exist in silver.products"),
        _r("ret_store_known", "store_id IS NULL OR _store_known", QUARANTINE, "referential integrity",
           "ret_unknown_fk", "store_id must exist in silver.stores"),
        _r("ret_not_before_first_sale", "first_sale_date IS NULL OR return_date IS NULL OR return_date >= first_sale_date",
           QUARANTINE, "consistency", "ret_before_sale", "an item cannot be returned before it was first sold at that store"),
        _r("ret_not_rescued", "_rescued_data IS NULL", QUARANTINE, "validity", "",
           "values that did not fit the schema were rescued by Auto Loader"),
        _r("ret_has_matching_sale", "first_sale_date IS NOT NULL OR NOT (_product_known AND _store_known)", WARN,
           "consistency", "ret_no_matching_sale", "the product was never sold at the store"),
        _r("ret_quantity_within_sold", "sold_qty IS NULL OR quantity IS NULL OR quantity <= sold_qty", WARN,
           "consistency", "ret_qty_exceeds_sold", "returned quantity exceeds everything ever sold at that store"),
        _r("ret_reason_present", "return_reason_raw IS NOT NULL", WARN, "completeness", "ret_reason_missing",
           "return_reason is blank; stored as UNKNOWN"),
        _r("ret_reason_known", f"return_reason_raw IS NULL OR upper(return_reason_raw) IN ({_sql_list(KNOWN_RETURN_REASONS)})",
           WARN, "validity", "ret_reason_unknown", "return_reason is not in the allowed list; stored as UNKNOWN"),
    ],
    "calendar": [
        _contract("calendar"),
        _r("cal_date_valid", "`date` IS NOT NULL", QUARANTINE, "validity", "cal_unparseable_date",
           "date must parse as M/d/yyyy"),
    ],
    "regions": [
        _contract("regions"),
        _r("region_id_valid", "region_id IS NOT NULL", QUARANTINE, "completeness", "", "region_id is a required integer"),
        _r("region_sales_region_present", "sales_region IS NOT NULL", QUARANTINE, "completeness",
           "region_blank_sales_region", "sales_region is required"),
        _r("region_sales_region_known", f"sales_region IS NULL OR sales_region IN ({_sql_list(KNOWN_SALES_REGIONS)})",
           WARN, "referential integrity", "region_unmapped_sales_region", "sales_region is not in the approved list"),
    ],
    "stores": [
        _contract("stores"),
        _r("store_id_valid", "store_id IS NOT NULL", QUARANTINE, "completeness", "", "store_id is a required integer"),
        _r("store_region_known", "_region_known", QUARANTINE, "referential integrity", "store_unknown_region",
           "region_id must exist in silver.regions"),
        _r("store_area_consistent", "grocery_sqft IS NULL OR total_sqft IS NULL OR grocery_sqft <= total_sqft", WARN,
           "consistency", "store_area_inconsistent", "grocery_sqft cannot exceed total_sqft"),
        _r("store_dates_consistent", "first_opened_date IS NULL OR last_remodel_date IS NULL OR first_opened_date <= last_remodel_date",
           WARN, "consistency", "store_dates_inconsistent", "first_opened_date cannot be after last_remodel_date"),
        _r("store_phone_valid", "store_phone IS NULL OR store_phone RLIKE '^[0-9]{3}-[0-9]{3}-[0-9]{4}$'", WARN,
           "validity", "store_bad_phone", "store_phone must look like 999-999-9999"),
    ],
    "promotions": [
        _contract("promotions"),
        _r("promo_id_valid", "promotion_id IS NOT NULL", QUARANTINE, "completeness", "", "promotion_id is a required integer"),
        _r("promo_dates_ordered", "start_date IS NOT NULL AND end_date IS NOT NULL AND end_date >= start_date", QUARANTINE,
           "validity", "promo_end_before_start", "end_date must not be before start_date"),
        _r("promo_discount_valid", "discount_pct > 0 AND discount_pct <= 100", QUARANTINE, "validity", "promo_bad_discount",
           "discount_pct must be above 0 and at most 100"),
        _r("promo_brand_known", "_brand_known", WARN, "referential integrity", "promo_unknown_brand",
           "product_brand must exist in silver.products"),
        _r("promo_no_overlap", "NOT _overlaps_earlier_promo", WARN, "consistency", "promo_overlap",
           "same brand, overlapping dates and region as an earlier promotion"),
    ],
    "customers_changes": [
        _contract("customers_changes"),
        _r("cust_id_valid", "customer_id IS NOT NULL", QUARANTINE, "completeness", "cust_blank_id",
           "customer_id is a required integer"),
        _r("cust_last_modified_valid", "last_modified IS NOT NULL", QUARANTINE, "validity", "",
           "last_modified is needed to order the versions"),
        _r("cust_children_numeric", "total_children IS NOT NULL AND num_children_at_home IS NOT NULL", QUARANTINE,
           "validity", "cust_wrong_type", "children counts must be integers"),
        _r("cust_country_known", f"customer_country IN ({_sql_list(KNOWN_COUNTRIES)})", QUARANTINE, "validity",
           "cust_unknown_country", "customer_country must be USA, Canada or Mexico"),
        _r("cust_birthdate_plausible", "birthdate IS NULL OR (birthdate >= DATE'1900-01-01' AND birthdate <= current_date())",
           WARN, "validity", "cust_bad_birthdate", "birthdate must be between 1900 and today"),
        _r("cust_email_valid", "email IS NULL OR email RLIKE '^[^@\\\\s]+@[^@\\\\s]+\\\\.[A-Za-z]{2,}$'", WARN, "validity",
           "cust_bad_email", "email must look like name@domain.tld"),
        _r("cust_contact_present", "email IS NOT NULL AND phone IS NOT NULL", WARN, "completeness",
           "cust_missing_contact", "email and phone should both be present"),
        _r("cust_member_card_valid", f"member_card IS NULL OR member_card IN ({_sql_list(KNOWN_MEMBER_CARDS)})", WARN,
           "validity", "cust_bad_member_card", "member_card must be Bronze, Silver, Golden or Normal"),
        _r("cust_open_after_birth", "acct_open_date IS NULL OR birthdate IS NULL OR acct_open_date >= birthdate", WARN,
           "consistency", "cust_open_before_birth", "account cannot be opened before the customer was born"),
    ],
    "products": [
        _contract("products"),
        _r("prod_id_valid", "product_id IS NOT NULL", QUARANTINE, "completeness", "prod_blank_id",
           "product_id is a required integer"),
        _r("prod_last_modified_valid", "last_modified IS NOT NULL", QUARANTINE, "validity", "",
           "last_modified is needed to pick the current version"),
        _r("prod_price_positive", "product_retail_price > 0", QUARANTINE, "validity", "prod_bad_price",
           "product_retail_price must be above 0"),
        _r("prod_cost_not_above_price", "product_cost IS NULL OR product_retail_price IS NULL OR product_cost <= product_retail_price",
           WARN, "consistency", "prod_cost_above_price", "cost should not exceed retail price"),
        _r("prod_brand_category_present", "product_brand IS NOT NULL AND product_category IS NOT NULL", WARN,
           "completeness", "prod_blank_brand_or_category", "brand and category should be present"),
        _r("prod_weight_non_negative", "product_weight IS NULL OR product_weight >= 0", WARN, "validity",
           "prod_negative_weight", "product_weight cannot be negative"),
        _r("prod_sku_unique", "product_sku IS NULL OR product_id IS NULL OR _sku_min_product_id = product_id", WARN,
           "uniqueness", "prod_duplicate_sku", "a SKU already belongs to a lower product_id"),
    ],
}


def _stream_common(ds):
    return [
        _contract(ds),
        _r(f"{ds}_json_valid", "_is_valid_json", QUARANTINE, "validity", "malformed_json",
           "the message must be valid JSON; the raw text is kept in the quarantine record"),
        _r(f"{ds}_event_id_present", "event_id IS NOT NULL", QUARANTINE, "completeness", "missing_id",
           "event_id is the deduplication key and is required"),
        _r(f"{ds}_timestamp_valid", "event_timestamp IS NOT NULL AND event_timestamp <= current_timestamp() + INTERVAL 5 MINUTES",
           QUARANTINE, "validity", "bad_timestamp", "event_timestamp must exist and cannot be in the future"),
    ]


RULES["online_orders"] = _stream_common("online_orders") + [
    _r("ord_order_id_present", "order_id IS NOT NULL", QUARANTINE, "completeness", "missing_id", "order_id is required"),
    _r("ord_event_type_known", f"event_type IN ({_sql_list(KNOWN_ORDER_EVENTS)})", QUARANTINE, "validity",
       "unknown_event_type", "event_type must be ORDER_PLACED or ORDER_CANCELLED"),
    _r("ord_quantity_positive", "quantity > 0", QUARANTINE, "validity", "bad_quantity", "quantity must be a positive integer"),
    _r("ord_customer_known", "customer_id IS NOT NULL AND _customer_known", QUARANTINE, "referential integrity", "unknown_fk",
       "customer_id must exist in silver.customers_changes"),
    _r("ord_store_known", "store_id IS NOT NULL AND _store_known", QUARANTINE, "referential integrity", "unknown_fk",
       "store_id must exist in silver.stores"),
    _r("ord_product_known", "product_id IS NOT NULL AND _product_known", QUARANTINE, "referential integrity", "unknown_fk",
       "product_id must exist in silver.products"),
    _r("ord_payment_known", f"payment_method IN ({_sql_list(KNOWN_PAYMENT_METHODS)})", QUARANTINE, "validity",
       "unknown_payment", "payment_method must be CARD, PAYPAL, GIFT_CARD or BANK_TRANSFER"),
    _r("ord_amount_consistent", "order_amount IS NULL OR unit_price IS NULL OR quantity IS NULL OR "
       "abs(order_amount - (unit_price * quantity - coalesce(discount_amount, 0))) < 0.01", WARN, "consistency",
       "amount_mismatch", "order_amount should equal unit_price x quantity minus discount_amount"),
    _r("ord_cancel_has_order", "event_type <> 'ORDER_CANCELLED' OR _placed_seen", WARN, "referential integrity",
       "orphan_cancel", "a cancellation should refer to an order that was placed"),
    _r("ord_not_late", f"event_timestamp IS NULL OR unix_timestamp(_kafka_timestamp) - unix_timestamp(event_timestamp) <= {LATE_SECONDS}",
       WARN, "consistency", "late", "the event reached Kafka more than 15 minutes after its event time"),
]

RULES["inventory_events"] = _stream_common("inventory_events") + [
    _r("inv_event_type_known", f"event_type IN ({_sql_list(KNOWN_INVENTORY_EVENTS)})", QUARANTINE, "validity",
       "unknown_event_type", "event_type must be RESTOCK, ADJUSTMENT or WRITE_OFF"),
    _r("inv_store_known", "store_id IS NOT NULL AND _store_known", QUARANTINE, "referential integrity", "unknown_fk",
       "store_id must exist in silver.stores"),
    _r("inv_product_known", "product_id IS NOT NULL AND _product_known", QUARANTINE, "referential integrity", "unknown_fk",
       "product_id must exist in silver.products"),
    _r("inv_quantity_not_zero", "quantity_change IS NOT NULL AND quantity_change <> 0", QUARANTINE, "validity",
       "zero_quantity", "a stock movement of zero is meaningless"),
    _r("inv_sign_matches_type", "event_type = 'ADJUSTMENT' OR (event_type = 'RESTOCK' AND quantity_change > 0) "
       "OR (event_type = 'WRITE_OFF' AND quantity_change < 0)", QUARANTINE, "consistency", "sign_mismatch",
       "RESTOCK must add stock and WRITE_OFF must remove stock"),
    _r("inv_not_late", f"event_timestamp IS NULL OR unix_timestamp(_kafka_timestamp) - unix_timestamp(event_timestamp) <= {LATE_SECONDS}",
       WARN, "consistency", "late", "the event reached Kafka more than 15 minutes after its event time"),
]


def rules_of(dataset, action=None):
    rs = RULES[dataset]
    return [r for r in rs if action is None or r.action == action]


def expectation_dict(dataset, action):
    """{rule_name: sql_expression} for @dlt.expect_all / _or_drop / _or_fail."""
    return {r.name: r.expr for r in rules_of(dataset, action)}


def catalogue_rows():
    """Rows for the rule catalogue (requirements 41 to 43): dataset, rule, dimension, action, defect, description."""
    return [(ds, r.name, r.dimension, r.action, r.defect, r.description) for ds, rs in RULES.items() for r in rs]


# ---------------------------------------------------------------------------
# Applying rules to a staged DataFrame
# ---------------------------------------------------------------------------
def _failed(rule):
    """Column that holds the rule name when the rule fails (NULL counts as failed), else NULL."""
    return F.when(~F.coalesce(F.expr(rule.expr), F.lit(False)), F.lit(rule.name))


def add_checks(df, dataset):
    """Adds _fail_reasons (array of quarantine rule names that failed) and _dq_flags (comma list of warn rules)."""
    q = [_failed(r) for r in rules_of(dataset, QUARANTINE)]
    w = [_failed(r) for r in rules_of(dataset, WARN)]
    out = df.withColumn("_fail_reasons", F.filter(F.array(*q), lambda x: x.isNotNull()) if q else F.array().cast("array<string>"))
    if w:
        flags = F.concat_ws(",", *w)
        out = out.withColumn("_dq_flags", F.when(flags == "", F.lit(None).cast("string")).otherwise(flags))
    else:
        out = out.withColumn("_dq_flags", F.lit(None).cast("string"))
    return out


def quarantine_frame(staged, dataset, raw_cols):
    """Rows that failed at least one quarantine rule, in one common layout for every dataset."""
    # batch datasets: JSON of the raw string columns; Kafka: the original message text
    raw_record = (F.col("_raw_payload") if raw_cols is None
                  else F.to_json(F.struct(*[F.col(f"_raw_{c}").alias(c) for c in raw_cols])))
    return (staged.filter(F.size("_fail_reasons") > 0)
            .select(F.lit(dataset).alias("dataset"),
                    F.col("_fail_reasons").alias("reasons"),
                    F.array_join("_fail_reasons", ",").alias("reason"),
                    raw_record.alias("raw_record"),
                    (F.col("_source_file") if raw_cols is not None
                     else F.concat_ws("/", F.col("_kafka_topic"), F.col("_kafka_partition").cast("string"),
                                      F.col("_kafka_offset").cast("string"))).alias("source_file"),
                    F.col("_ingested_at").alias("ingested_at")))


# ---------------------------------------------------------------------------
# Safe typing helpers: a bad value becomes NULL (and a rule catches it); nothing ever raises.
# ---------------------------------------------------------------------------
def raw(df, name, optional=False):
    """String column, trimmed, blank -> NULL.

    optional=True is for columns that may not exist in Bronze yet (qty, channel, _rescued_data). They are read through
    the row's JSON, which gives NULL when the column is absent, so the code never has to look at the table schema."""
    if optional:
        col = F.get_json_object(F.to_json(F.struct("*")), f"$.{name}")
    else:
        col = F.col(name).cast("string")
    t = F.trim(col)
    return F.when(t == "", F.lit(None).cast("string")).otherwise(t)


def to_int(c):
    return F.expr(f"try_cast({c} AS INT)")


def to_decimal(c, precision=10, scale=2):
    return F.expr(f"try_cast({c} AS DECIMAL({precision},{scale}))")


def to_double(c):
    return F.expr(f"try_cast({c} AS DOUBLE)")


def to_date_mdy(c):
    return F.expr(f"CAST(try_to_timestamp({c}, 'M/d/yyyy') AS DATE)")


def to_date_iso(c):
    return F.expr(f"CAST(try_to_timestamp({c}, 'yyyy-MM-dd') AS DATE)")


def to_date_any(c):
    """ISO first, then M/d/yyyy (Mongo documents may carry either)."""
    return F.coalesce(F.expr(f"CAST(try_to_timestamp({c}, 'yyyy-MM-dd') AS DATE)"), F.expr(f"CAST(try_to_timestamp({c}, 'M/d/yyyy') AS DATE)"))


def to_ts(c):
    return F.expr(f"try_cast({c} AS TIMESTAMP)")


def to_bool01(c):
    return F.expr(f"CASE WHEN lower({c}) IN ('1','true') THEN TRUE WHEN lower({c}) IN ('0','false') THEN FALSE END")


def row_hash(*cols):
    return F.sha2(F.concat_ws("|", *[F.coalesce(c, F.lit("")) for c in cols]), 256)


def drop_exact_duplicates(df, raw_cols, order=("_ingested_at", "_source_file")):
    """Keeps the earliest copy of rows whose raw values are all identical."""
    w = Window.partitionBy(*[f"_raw_{c}" for c in raw_cols]).orderBy(*order)
    return df.withColumn("_dup_rn", F.row_number().over(w)).filter("_dup_rn = 1")


def keep_one_per_key(df, key_cols, latest=True):
    """Keeps the latest (or the first) row per business key, by Bronze ingestion order."""
    order = [F.col("_ingested_at").desc(), F.col("_source_file").desc()] if latest else [F.col("_ingested_at").asc(), F.col("_source_file").asc()]
    w = Window.partitionBy(*key_cols).orderBy(*order)
    return df.withColumn("_keep_rn", F.row_number().over(w)).filter("_keep_rn = 1")


def known_flag(df, key, ref_df, ref_key, flag):
    """Adds a boolean column: does df[key] exist in ref_df[ref_key]? (NULL keys give FALSE)

    Helper columns are named after the flag so several flags can be chained, and nothing is dropped by name
    (the final select of each table chooses its columns)."""
    k, h = f"_k_{flag}", f"_h_{flag}"
    # groupBy instead of distinct(): distinct() makes some engines analyse the plan while the pipeline is still being defined
    keys = ref_df.select(F.col(ref_key).alias(k)).where(F.col(k).isNotNull()).groupBy(k).agg(F.max(F.lit(True)).alias(h))
    joined = df.join(F.broadcast(keys), F.col(key) == F.col(k), "left")
    return joined.withColumn(flag, F.coalesce(F.col(h), F.lit(False)))

# ---------------------------------------------------------------------------
# Pipeline glue (needs the dlt module, imported inside the functions so the rest of this file runs in plain unit tests)
# Pipeline setting used: source_catalog = catalog that holds the bronze schema (default capstone_db_ws).
# ---------------------------------------------------------------------------
from pyspark.sql import SparkSession


def _spark():
    return SparkSession.getActiveSession()


def source_catalog():
    return _spark().conf.get("source_catalog", "capstone_db_ws")


def bronze(dataset):
    """Reads the Bronze table of a dataset as a batch DataFrame (the Silver table becomes a materialized view)."""
    return _spark().read.table(f"{source_catalog()}.bronze.{BRONZE_TABLES[dataset]}")


def checks(dataset):
    import dlt
    """Attaches the dataset's rules as pipeline expectations: fail stops the update, quarantine drops the row,
    warn keeps it and only counts the failure. The same rule dictionary builds the quarantine table."""
    def decorate(fn):
        for action, decorator in ((FAIL, dlt.expect_all_or_fail), (QUARANTINE, dlt.expect_all_or_drop), (WARN, dlt.expect_all)):
            rules = expectation_dict(dataset, action)
            if rules:
                fn = decorator(rules)(fn)
        return fn
    return decorate


def describe(purpose, grain, source, extra=""):
    """Table comment with purpose, grain, owner, source and quality expectation (project rule)."""
    return f"Purpose: {purpose} Grain: {grain} Source: {source} Owner: Silver team. Quality: rules in rules.py. {extra}".strip()


MONGO_DATASETS = ("customers", "products")   # Mongo Bronze has no _source_file; the source is the system and batch


def base_stage(dataset, raw_cols, extra_raw=()):
    """Bronze rows as trimmed strings (_raw_<col>), lineage columns, and exact duplicates removed.

    raw_cols must exist in Bronze (a missing one stops the update with the engine's unresolved column error, which is
    the broken contract signal). extra_raw columns may be absent. Bad VALUES never stop anything: they become NULL later
    and a rule catches them."""
    b = bronze(dataset)
    if dataset in MONGO_DATASETS:
        src = F.concat_ws("/", F.col("_source_system"), F.col("_batch_id"))
        rescued = raw(b, "_rescued_data", optional=True)
    else:
        src = F.col("_source_file")
        rescued = raw(b, "_rescued_data")
    cols = [raw(b, c).alias(f"_raw_{c}") for c in raw_cols]
    cols += [raw(b, c, optional=True).alias(f"_raw_{c}") for c in extra_raw]
    cols += [rescued.alias("_rescued_data"), src.alias("_source_file"), F.col("_ingested_at")]
    return drop_exact_duplicates(b.select(*cols), raw_cols)


def publish(dataset, stage, raw_cols, project, table, comment, keep=None):
    import dlt
    """Registers the four objects every Silver table needs.

    {dataset}_stage        view: typed rows + helper columns + _fail_reasons + _dq_flags
    {dataset}_checked      temporary table: the rules as pipeline expectations (this is where the metrics come from)
    {table}                clean table: rows with no failed quarantine rule, projected to the final columns
    quarantine.{table}     quarantine table: the failed rows with reasons and the raw record
    keep: optional function(df) -> df applied to GOOD rows only (e.g. keep the latest version per key)
    """
    stage_name, checked_name = f"{dataset}_stage", f"{dataset}_checked"

    @dlt.view(name=stage_name)
    def _stage():
        return add_checks(stage(), dataset)

    @dlt.table(name=checked_name, temporary=True, comment=f"Rule evaluation for {dataset}; not published.")
    @checks(dataset)
    def _checked():
        return dlt.read(stage_name)

    @dlt.table(name=table, comment=comment, table_properties={"quality": "silver"})
    def _clean():
        good = dlt.read(checked_name).filter(F.size("_fail_reasons") == 0)
        if keep is not None:
            good = keep(good)
        return project(good)

    @dlt.table(name=f"quarantine.{table}",
               comment=f"Rows rejected from silver.{table}, with the failed rule names and the raw record. "
                       f"Contains personal data: engineers only. Owner: Silver team.",
               table_properties={"quality": "quarantine"})
    def _quarantine():
        return quarantine_frame(dlt.read(stage_name), dataset, raw_cols)


# ---------------------------------------------------------------------------
# Streaming glue (silver_kafka.py)
# ---------------------------------------------------------------------------
def bronze_stream(dataset):
    """Incremental read of a Bronze Kafka table: new rows only, tracked by the pipeline checkpoint."""
    return _spark().readStream.table(f"{source_catalog()}.bronze.{BRONZE_TABLES[dataset]}")


def bronze_snapshot(dataset):
    """Batch (non streaming) read of a Bronze Kafka table."""
    return _spark().read.table(f"{source_catalog()}.bronze.{BRONZE_TABLES[dataset]}")


def silver_ref(name):
    """Static read of a Silver table written by the batch pipeline (used for foreign key checks)."""
    return _spark().read.table(f"{source_catalog()}.silver.{name}")


DEDUPE_STREAMING = True   # unit tests on plain DataFrames switch this off


def dedupe_events(df):
    """One row per event_id. A streaming read uses a watermark so state stays small; a batch read (unit tests) does not.

    The watermark column is the event time capped at the Kafka arrival time, so one event stamped in the future
    cannot push the watermark ahead and make every normal event look old. Messages without an event_id (malformed or
    missing id) are never merged with each other: their key is partition and offset."""
    key = F.coalesce(F.col("event_id"), F.concat(F.lit("NOID-"), F.col("_kafka_partition").cast("string"), F.lit("-"),
                                                F.col("_kafka_offset").cast("string")))
    out = (df.withColumn("_dedupe_key", key)
             .withColumn("_event_time_capped", F.coalesce(F.least(F.col("event_timestamp"), F.col("_kafka_timestamp")),
                                                          F.col("_kafka_timestamp"))))
    if DEDUPE_STREAMING:
        return (out.withWatermark("_event_time_capped", WATERMARK).dropDuplicatesWithinWatermark(["_dedupe_key"]))
    return out.dropDuplicates(["_dedupe_key"])


def publish_stream(dataset, stage, project, table, comment):
    """Streaming twin of publish(): stage view -> checked streaming table (expectations) -> clean + quarantine tables."""
    import dlt
    stage_name, checked_name = f"{dataset}_stage", f"{dataset}_checked"

    @dlt.view(name=stage_name)
    def _stage():
        return add_checks(stage(), dataset)

    @dlt.table(name=checked_name, temporary=True, comment=f"Rule evaluation for {dataset}; not published.")
    @checks(dataset)
    def _checked():
        return dlt.read_stream(stage_name)

    @dlt.table(name=table, comment=comment, table_properties={"quality": "silver"})
    def _clean():
        return project(dlt.read_stream(checked_name).filter(F.size("_fail_reasons") == 0))

    @dlt.table(name=f"quarantine.{table}",
               comment=f"Events rejected from silver.{table}, with the failed rule names and the original message. "
                       f"Engineers only. Owner: Silver team.",
               table_properties={"quality": "quarantine"})
    def _quarantine():
        return quarantine_frame(dlt.read_stream(stage_name), dataset, None)
