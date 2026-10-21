"""Shared Silver helpers: Bronze stream reader, typing, quality-rule builders and publish().

Silver = quality check, quarantine, cleaning and typing only. Every table is a streaming table with a twin quarantine table.
A rule is (action, kpi, name, SQL condition that is TRUE for a good row). A missing value (NULL result) passes: completeness rules catch it.
  quarantine  built-in expectation ON VIOLATION DROP ROW; the row is also kept in quarantine.<table> with its reasons
  warn        built-in expectation (row kept, violation counted); the rule is listed in dq_flags
  fail        reserved: expect_all_or_fail (only the Bronze lineage check uses it, Bronze must provide _ingested_at)
Exact duplicates are the only rows removed silently. Dimension datasets (scd2=...) are SCD Type 2 AUTO CDC targets:
one row per version with __START_AT and __END_AT (NULL while current).
Flow per dataset: Bronze strings -> <n>_typed (trim, type, rule helper columns) -> <n>_checked (expectations drop bad rows)
-> silver.<n> (clean columns, SCD2 for dimensions); quarantine.<n> keeps the rows that failed.
Silver runs as two pipelines (batch: CSV + Mongo, streaming: Kafka). Each one also publishes its own metrics table
logging.dq_metrics_<pipeline> (publish_metrics below); the view logging.dq_metrics puts the two together.
"""
from functools import reduce

import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

QUARANTINE, WARN = "quarantine", "warn"
REGISTRY = {}   # silver table -> {"bronze": dataset, "rules": [...]} for the tables of THIS pipeline, read by publish_metrics()
LOCAL = set()   # names published by this pipeline: read with dlt.read; any other Silver table is read by its full name
METRIC_COLUMNS = ["table_name", "kpi", "rule", "action", "records_checked", "records_failed", "failure_pct", "run_ts"]


def spark():
    return SparkSession.getActiveSession() or SparkSession.active()


def bronze_name(dataset):
    """Pipeline configuration `source_catalog` is required (no default): DEV, TEST and PROD use different catalogs."""
    return f"{spark().conf.get('source_catalog')}.bronze.bronze_{dataset}"


def silver_ref(table):
    """Static DataFrame of silver.<table> for a referential check.

    Parameters: table (str), name of a Silver table. Returns: DataFrame. A table of this pipeline is read with dlt.read
    (dependency tracked); a table of the other pipeline (streaming checks batch dimensions) is read by its full name."""
    if table in LOCAL:
        return dlt.read(table)
    return spark().read.table(f"{spark().conf.get('source_catalog')}.silver.{table}")


# ----------------------------------------------------------------------------- typing (a bad value becomes NULL)
def text(df, name, optional=False):
    """Trimmed string column, blank becomes NULL. optional=True gives NULL when Bronze has no such column yet."""
    col = F.get_json_object(F.to_json(F.struct("*")), f"$.{name}") if optional else F.col(name).cast("string")
    return F.when(F.trim(col) == "", F.lit(None).cast("string")).otherwise(F.trim(col))


def date_mdy(c):
    return F.expr(f"CAST(try_to_timestamp({c}, 'M/d/yyyy') AS DATE)")


def convert(c, kind):
    """text, date (M/d/yyyy), date_any (ISO or M/d/yyyy), flag (1/0/true/false), or any SQL type such as int."""
    if kind == "text":
        return F.col(c)
    if kind == "date":
        return date_mdy(c)
    if kind == "date_any":
        return F.coalesce(F.expr(f"CAST(try_to_timestamp({c}, 'yyyy-MM-dd') AS DATE)"), date_mdy(c))
    if kind == "flag":
        return F.expr(f"CASE WHEN lower({c}) = 'true' OR try_cast({c} AS DOUBLE) = 1 THEN TRUE "
                      f"WHEN lower({c}) = 'false' OR try_cast({c} AS DOUBLE) = 0 THEN FALSE END")
    return F.expr(f"try_cast({c} AS {kind})")


def typed(df, spec):
    """Adds the typed columns of spec {column: kind} from their _raw_<column> strings; a bad value becomes NULL."""
    return df.withColumns({c: convert(f"_raw_{c}", kind) for c, kind in spec.items()})


def sql_list(values):
    return ", ".join("'" + v + "'" for v in values)


def bronze_stream(dataset, columns, optional=(), key=None):
    """Bronze table as a stream of trimmed strings (_raw_<col>) without exact duplicates.

    `columns` must exist in Bronze (a missing one stops the update: broken contract); `optional` ones may be absent.
    Also adds _raw_record (JSON, kept in quarantine), _source, _rescued_data and _ingested_at.
    Duplicates are rows equal on `key` (default: every column). One state row is kept per key (fine at this scale; Kafka uses a watermark)."""
    b = spark().readStream.table(bronze_name(dataset))
    names = [*columns, *optional]
    raw = [text(b, c, c in optional).alias(f"_raw_{c}") for c in names]
    source = F.coalesce(text(b, "_source_file", True), F.concat_ws("/", F.col("_source_system"), F.col("_batch_id")))
    s = b.select(*raw, text(b, "_rescued_data", True).alias("_rescued_data"), source.alias("_source"),
                 F.to_json(F.struct(*[text(b, c, c in optional).alias(c) for c in names])).alias("_raw_record"), F.col("_ingested_at"))
    return s.dropDuplicates([f"_raw_{c}" for c in (key or names)])


# ----------------------------------------------------------------------------- rule builders (one per quality KPI)
def complete(*cols, action=QUARANTINE):
    return [(action, "completeness", c, f"{c} IS NOT NULL") for c in cols]


def _kpi(kpi):
    return lambda name, cond, action=QUARANTINE: [(action, kpi, name, cond)]


valid, accurate, consistent = _kpi("validity"), _kpi("accuracy"), _kpi("consistency")


def known_flag(df, key, ref_df, ref_key, flag):
    """Adds a boolean column `flag`: does df[key] exist in ref_df[ref_key]?"""
    k, h = f"_k_{flag}", f"_h_{flag}"
    keys = ref_df.select(F.col(ref_key).alias(k)).where(F.col(k).isNotNull()).groupBy(k).agg(F.max(F.lit(True)).alias(h))
    return df.join(F.broadcast(keys), F.col(key) == F.col(k), "left").withColumn(flag, F.coalesce(F.col(h), F.lit(False)))


def failed(rules):
    """Array of 'kpi:name' for every rule a row fails."""
    checks = [F.when(~F.coalesce(F.expr(cond), F.lit(True)), F.lit(f"{kpi}:{name}")) for _, kpi, name, cond in rules]
    return F.filter(F.array(*checks) if checks else F.array().cast("array<string>"), lambda x: x.isNotNull())


def expectations(rules, action):
    """{expectation name: SQL condition} for the rules with this action. A NULL result passes, like in failed()."""
    return {f"{kpi}_{name}": f"coalesce({cond}, true)" for a, kpi, name, cond in rules if a == action}


def expect(decorator, rules):
    """Applies a dlt expectation decorator (expect_all, expect_all_or_drop ...) only when there are rules (an empty set is not allowed)."""
    return decorator(rules) if rules else (lambda f: f)


def publish(name, bronze, df, columns, rules, comment, refs=None, with_file=False, scd2=None):
    """Registers the datasets of one Silver table: <n>_typed, <n>_checked (temporary), silver.<n>, quarantine.<n>.

    name     Silver table name
    bronze   Bronze dataset it is read from (used by the metrics)
    df       function -> DataFrame from bronze_stream() with typed columns
    columns  final business columns, names or expressions (ingestion_ts and dq_flags, plus source_file if with_file, are appended)
    rules    list of (action, kpi, name, condition); refs adds referential-integrity rules
    refs     {column: (silver table, key[, action])} referential-integrity checks against another Silver table
    scd2     {"keys": [...], "sequence": column}: silver.<n> becomes an AUTO CDC SCD2 table fed by the view <n>_clean
    Returns nothing."""
    refs = refs or {}
    rules = list(rules) + [(r[2] if len(r) > 2 else QUARANTINE, "referential_integrity", c, f"{c} IS NULL OR _ref_{c}")
                           for c, r in refs.items()]
    REGISTRY[name] = {"bronze": bronze, "rules": rules}
    LOCAL.add(name)
    q_rules = [r for r in rules if r[0] == QUARANTINE]
    w_rules = [r for r in rules if r[0] == WARN]

    @dlt.view(name=f"{name}_typed")
    def _typed():   # typed rows + helper columns the rules need (_ref_*, _rescued_data ...) + the failed and warned rule names
        d = df()
        for col, (table, key, *_) in refs.items():
            d = known_flag(d, col, silver_ref(table), key, f"_ref_{col}")
        return d.withColumn("_failed", failed(q_rules)).withColumn("_warned", failed(w_rules))

    @dlt.table(name=f"{name}_checked", temporary=True, comment="Rows that passed the quarantine rules (not published).")
    @expect(dlt.expect_all_or_drop, expectations(rules, QUARANTINE))
    @expect(dlt.expect_all, expectations(rules, WARN))
    def _checked():   # the expectations live here: the pipeline UI and event log count every violation per rule
        return dlt.read_stream(f"{name}_typed")

    def clean():
        flags = F.when(F.size("_warned") > 0, F.concat_ws(",", "_warned"))
        meta = [F.col("_ingested_at").alias("ingestion_ts"), flags.alias("dq_flags")]
        if with_file:
            meta.insert(0, F.col("_source").alias("source_file"))
        return dlt.read_stream(f"{name}_checked").select(*columns, *meta)

    lineage = {f"{name}_bronze_lineage": "ingestion_ts IS NOT NULL"}
    props = {"quality": "silver"}
    if scd2:
        auto_cdc = getattr(dlt, "create_auto_cdc_flow", None) or dlt.apply_changes   # apply_changes is the older name
        dlt.view(name=f"{name}_clean")(clean)
        dlt.create_streaming_table(name=name, comment=comment, table_properties=props, expect_all_or_fail=lineage)
        auto_cdc(target=name, source=f"{name}_clean", keys=scd2["keys"], sequence_by=F.col(scd2["sequence"]), stored_as_scd_type=2)
    else:
        dlt.table(name=name, comment=comment, table_properties=props)(dlt.expect_all_or_fail(lineage)(clean))

    @dlt.table(name=f"quarantine.{name}", table_properties={"quality": "quarantine"},
               comment=f"Rows rejected from silver.{name} with the failed rules and the raw record. Engineers only.")
    def _quarantine():
        return (dlt.read_stream(f"{name}_typed").filter(F.size("_failed") > 0)
                .select(F.lit(name).alias("dataset"), F.col("_failed").alias("reasons"), F.col("_raw_record").alias("raw_record"),
                        F.col("_source").alias("source_file"), F.col("_ingested_at").alias("ingestion_ts")))


def describe(purpose, grain, source, extra=""):
    """Table comment: purpose, grain, source, owner and where the quality rules live."""
    return f"Purpose: {purpose} Grain: {grain} Source: {source} Owner: Silver team. Quality: rules in this file. {extra}".strip()


# ----------------------------------------------------------------------------- data-quality metrics (built next to the tables)
def table_metrics(name, spec):
    """Metrics of one Silver table: one row per rule plus the exact-duplicate row.

    Parameters: name (str) Silver table, spec (dict) its REGISTRY entry. Returns: DataFrame with METRIC_COLUMNS.
    records_checked = Bronze rows that reached the rules (silver + quarantine); records_failed = rows that broke the rule
    (quarantine rules counted from quarantine.reasons, warn rules from silver.dq_flags); uniqueness compares with Bronze."""
    cat = spark().conf.get("source_catalog")
    s, q = spark().read.table(f"{cat}.silver.{name}"), spark().read.table(f"{cat}.quarantine.{name}")
    out = s.groupBy().count().withColumnRenamed("count", "n_silver").crossJoin(q.groupBy().count().withColumnRenamed("count", "n_quar"))
    out = out.crossJoin(spark().read.table(bronze_name(spec["bronze"])).groupBy().count().withColumnRenamed("count", "n_bronze"))
    rules = spark().createDataFrame([(a, k, r, f"{k}:{r}") for a, k, r, _ in spec["rules"]],
                                    "action string, kpi string, rule string, reason string")
    fails = (q.select(F.explode("reasons").alias("reason")).unionByName(s.select(F.explode(F.split("dq_flags", ",")).alias("reason")))
              .groupBy("reason").agg(F.count("*").alias("records_failed")))
    per_rule = (rules.join(fails, "reason", "left").crossJoin(out)
                .select("kpi", "rule", "action", (F.col("n_silver") + F.col("n_quar")).alias("records_checked"),
                        F.coalesce("records_failed", F.lit(0)).alias("records_failed")))
    dups = out.select(F.lit("uniqueness").alias("kpi"), F.lit("exact_duplicate").alias("rule"), F.lit("drop").alias("action"),
                      F.col("n_bronze").alias("records_checked"), (F.col("n_bronze") - F.col("n_silver") - F.col("n_quar")).alias("records_failed"))
    pct = F.when(F.col("records_checked") > 0, F.round(F.col("records_failed") / F.col("records_checked") * 100, 4))
    return (per_rule.unionByName(dups).withColumn("table_name", F.lit(name)).withColumn("failure_pct", pct)
            .withColumn("run_ts", F.current_timestamp()).select(*METRIC_COLUMNS))


def publish_metrics(pipeline):
    """Registers the materialized view logging.dq_metrics_<pipeline> (one row per table and rule of THIS pipeline).

    Parameters: pipeline (str), "batch" or "streaming". Returns: nothing. Call once per pipeline; the query runs after every
    publish() of the pipeline has registered its rules. It is a materialized view because the counts need a full recompute."""
    @dlt.table(name=f"logging.dq_metrics_{pipeline}", table_properties={"quality": "silver"},
               comment=f"Purpose: data-quality summary of the {pipeline} Silver pipeline. Grain: one row per table and rule. "
                       "Source: silver.* and quarantine.* tables. Owner: Silver team. failure_pct = records_failed / records_checked * 100.")
    def _metrics():
        return reduce(lambda a, b: a.unionByName(b), [table_metrics(n, spec) for n, spec in REGISTRY.items()])