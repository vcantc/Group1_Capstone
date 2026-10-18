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
