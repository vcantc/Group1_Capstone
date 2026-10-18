"""Shared Silver helpers: Bronze readers, typing, and publish(), which builds the clean and quarantine tables.

A quality rule is a SQL condition that is TRUE for a good row (NULL counts as failed). Each table lists its rules in
three groups: quarantine (row goes to quarantine.<table>), warn (row is kept, rule name is written to dq_flags) and
an automatic contract rule (fail: Bronze must provide _ingested_at). One rule list feeds both the expectations of the
clean table and the quarantine table, so the two can never disagree.
"""
import dlt
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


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


# ----------------------------------------------------------------------------- stage helpers
def base_stage(dataset, columns, optional=()):
    """Bronze rows as trimmed strings (_raw_<col>) with exact duplicates removed.

    `columns` must exist in Bronze (a missing one stops the update: broken contract). `optional` columns may be absent.
    Also adds _raw_record (the raw values as JSON, kept in quarantine), _source and _rescued_data."""
    b = spark().read.table(bronze_name(dataset))
    raw = [text(b, c).alias(f"_raw_{c}") for c in columns] + [text(b, c, True).alias(f"_raw_{c}") for c in optional]
    source = F.coalesce(text(b, "_source_file", True), F.concat_ws("/", F.col("_source_system"), F.col("_batch_id")))
    s = b.select(*raw, text(b, "_rescued_data", True).alias("_rescued_data"), source.alias("_source"),
                 F.to_json(F.struct(*[text(b, c).alias(c) for c in columns], *[text(b, c, True).alias(c) for c in optional])).alias("_raw_record"), F.col("_ingested_at"))
    w = Window.partitionBy(*[f"_raw_{c}" for c in columns]).orderBy("_ingested_at", "_source")
    return s.withColumn("_dup_rn", F.row_number().over(w)).filter("_dup_rn = 1")


def known_flag(df, key, ref_df, ref_key, flag):
    """Adds a boolean column `flag`: does df[key] exist in ref_df[ref_key]? NULL keys give FALSE."""
    k, h = f"_k_{flag}", f"_h_{flag}"
    keys = ref_df.select(F.col(ref_key).alias(k)).where(F.col(k).isNotNull()).groupBy(k).agg(F.max(F.lit(True)).alias(h))
    return df.join(F.broadcast(keys), F.col(key) == F.col(k), "left").withColumn(flag, F.coalesce(F.col(h), F.lit(False)))


def keep_latest(df, keys):
    """One row per business key: the one Bronze loaded last."""
    w = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc(), F.col("_source").desc())
    return df.withColumn("_keep_rn", F.row_number().over(w)).filter("_keep_rn = 1")


def meta(with_file=False):
    """Metadata columns every clean table ends with; source_file only for transactions and returns."""
    cols = [F.col("_ingested_at").alias("ingestion_ts"), F.col("_dq_flags").alias("dq_flags")]
    return [F.col("_source").alias("source_file")] + cols if with_file else cols


# ----------------------------------------------------------------------------- publish
def publish(name, stage, quarantine, warn, select, comment, keep=None, stream=False):
    """Registers {name}_stage (view), {name}_checked (temporary, expectations), silver.{name} and quarantine.{name}.

    stage()      DataFrame with typed columns, helper flags used by the rules, _raw_record, _source, _ingested_at
    quarantine   {rule: condition} rows failing any of these go to quarantine
    warn         {rule: condition} failures are counted and written to dq_flags
    select       function(df) -> the final columns
    keep         optional function(df) applied to the good rows only (for example latest version per key)"""
    read = dlt.read_stream if stream else dlt.read
    contract = {f"{name}_bronze_lineage": "_ingested_at IS NOT NULL"}

    def failed(rules):
        return [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(rule)) for rule, cond in rules.items()]

    @dlt.view(name=f"{name}_stage")
    def _stage():
        flags = F.concat_ws(",", *failed(warn)) if warn else F.lit("")
        return (stage().withColumn("_fail_reasons", F.filter(F.array(*failed(quarantine)), lambda x: x.isNotNull()))
                       .withColumn("_dq_flags", F.when(flags == "", F.lit(None).cast("string")).otherwise(flags)))

    def _checked():
        return read(f"{name}_stage")

    for expect, rules in ((dlt.expect_all_or_fail, contract), (dlt.expect_all_or_drop, quarantine), (dlt.expect_all, warn)):
        if rules:
            _checked = expect(rules)(_checked)
    dlt.table(name=f"{name}_checked", temporary=True, comment=f"Rule evaluation for {name}; not published.")(_checked)

    @dlt.table(name=name, comment=comment, table_properties={"quality": "silver"})
    def _clean():
        good = read(f"{name}_checked").filter(F.size("_fail_reasons") == 0)
        return select(keep(good) if keep else good)

    @dlt.table(name=f"quarantine.{name}", table_properties={"quality": "quarantine"},
               comment=f"Rows rejected from silver.{name} with the failed rule names and the raw record. Engineers only.")
    def _quarantine():
        return (read(f"{name}_stage").filter(F.size("_fail_reasons") > 0)
                .select(F.lit(name).alias("dataset"), F.col("_fail_reasons").alias("reasons"),
                        F.col("_raw_record").alias("raw_record"), F.col("_source").alias("source_file"),
                        F.col("_ingested_at").alias("ingestion_ts")))


def describe(purpose, grain, source, extra=""):
    """Table comment: purpose, grain, source, owner and where the quality rules live."""
    return f"Purpose: {purpose} Grain: {grain} Source: {source} Owner: Silver team. Quality: rules in this file. {extra}".strip()
