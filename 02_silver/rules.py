"""Shared Silver helpers: Bronze stream reader, typing, quality-rule builders and publish().

Silver = quality check, quarantine, cleaning and typing only. Every table is a streaming table with a twin quarantine table.
A rule is (action, kpi, name, SQL condition that is TRUE for a good row). A missing value (NULL result) passes: completeness rules catch it.
  quarantine  row goes to quarantine.<table>, not to silver
  warn        row is kept, the rule is listed in dq_flags
  fail        the update stops (Bronze must provide _ingested_at)
Exact duplicates are the only rows removed silently. Dimension datasets (scd2=...) are SCD Type 2 AUTO CDC targets:
one row per version with __START_AT and __END_AT (NULL while current). Counts per rule: logging.dq_metrics.
"""
import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

QUARANTINE, WARN = "quarantine", "warn"
REGISTRY = {}   # silver table -> {"bronze": dataset, "rules": [...]}, read by logging.dq_metrics


def spark():
    return SparkSession.getActiveSession() or SparkSession.active()


def bronze_name(dataset):
    """Pipeline configuration `source_catalog` is required (no default): DEV, TEST and PROD use different catalogs."""
    return f"{spark().conf.get('source_catalog')}.bronze.bronze_{dataset}"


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


def publish(name, bronze, df, columns, rules, comment, refs=None, with_file=False, scd2=None):
    """Registers streaming tables silver.<name> and quarantine.<name>.

    df       function -> DataFrame from bronze_stream() with typed columns
    columns  final business columns, names or expressions (ingestion_ts and dq_flags, plus source_file if with_file, are appended)
    refs     {column: (silver table, key[, action])} referential-integrity checks against another Silver table
    scd2     {"keys": [...], "sequence": column}: silver.<name> becomes an AUTO CDC SCD2 table fed by the view <name>_clean"""
    refs = refs or {}
    rules = list(rules) + [(r[2] if len(r) > 2 else QUARANTINE, "referential_integrity", c, f"{c} IS NULL OR _ref_{c}")
                           for c, r in refs.items()]
    REGISTRY[name] = {"bronze": bronze, "rules": rules}
    q_rules = [r for r in rules if r[0] == QUARANTINE]
    w_rules = [r for r in rules if r[0] == WARN]

    def checked():
        d = df()
        for col, (table, key, *_) in refs.items():
            d = known_flag(d, col, dlt.read(table), key, f"_ref_{col}")
        return d.withColumn("_failed", failed(q_rules)).withColumn("_warned", failed(w_rules))

    def clean():
        d = checked().filter(F.size("_failed") == 0)
        flags = F.when(F.size("_warned") > 0, F.concat_ws(",", "_warned"))
        meta = [F.col("_ingested_at").alias("ingestion_ts"), flags.alias("dq_flags")]
        if with_file:
            meta.insert(0, F.col("_source").alias("source_file"))
        return d.select(*columns, *meta)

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
        return (checked().filter(F.size("_failed") > 0)
                .select(F.lit(name).alias("dataset"), F.col("_failed").alias("reasons"), F.col("_raw_record").alias("raw_record"),
                        F.col("_source").alias("source_file"), F.col("_ingested_at").alias("ingestion_ts")))


def describe(purpose, grain, source, extra=""):
    """Table comment: purpose, grain, source, owner and where the quality rules live."""
    return f"Purpose: {purpose} Grain: {grain} Source: {source} Owner: Silver team. Quality: rules in this file. {extra}".strip()
