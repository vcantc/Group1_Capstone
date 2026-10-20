"""Test-only `dlt` module that maps the Databricks decorators onto open-source Spark Declarative Pipelines (pyspark.pipelines).

The real engine does the graph analysis (names, dependencies, cycles, batch vs streaming flows, table creation).
Expectations are emulated: drop rules become filters; warn and fail rules are only checked for valid SQL.
"""
import os

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

STREAM_TABLES = set(filter(None, os.environ.get("STREAM_TABLES", "").split(",")))   # names that are streaming tables in this pipeline


def _is_stream(name):
    return name.replace("quarantine.", "") in STREAM_TABLES


def _attach(kind):
    def deco(rules):
        def wrap(fn):
            fn.__dict__.setdefault("_expect", []).append((kind, dict(rules)))
            return fn
        return wrap
    return deco


expect_all = _attach("warn")
expect_all_or_drop = _attach("drop")
expect_all_or_fail = _attach("fail")


def _with_expectations(fn):
    expectations = getattr(fn, "_expect", [])

    def query():
        df = fn()
        for kind, rules in expectations:
            for _, expr in rules.items():
                if kind == "drop":
                    df = df.filter(F.coalesce(F.expr(expr), F.lit(False)))
                else:   # warn / fail: the expression must at least resolve against the table
                    df = df.filter(F.coalesce(F.expr(expr), F.lit(False)) | F.lit(True))
        return df
    query.__name__ = fn.__name__
    return query


_REG = {}   # name -> query function; dlt.read inlines these (the open-source engine analyses eagerly, Databricks resolves lazily)


def view(name=None, **kw):
    """Only registers the query: the only views are AUTO CDC sources, which the stand-in below reads directly."""
    def wrap(fn):
        _REG[name or fn.__name__] = _with_expectations(fn)
        return fn
    return wrap


def table(name=None, temporary=False, comment=None, table_properties=None, **kw):
    def wrap(fn):
        q = _with_expectations(fn)
        n = name or fn.__name__
        if not _is_stream(n):
            _REG[n] = q
        if temporary:
            return dp.temporary_view(q, name=n)
        if _is_stream(n):
            return dp.table(q, name=n, comment=comment, table_properties=table_properties)
        return dp.materialized_view(q, name=n, comment=comment, table_properties=table_properties)
    return wrap


def create_streaming_table(name=None, **kw):
    """The target is defined by create_auto_cdc_flow below (the open-source engine has no AUTO CDC)."""


def create_auto_cdc_flow(target, source, keys, sequence_by, stored_as_scd_type=1, except_column_list=(), **kw):
    """Test-only stand-in for Databricks AUTO CDC SCD2: one row per version with __START_AT (the sequence value) and
    __END_AT (the next version's sequence value, NULL for the current one), computed with a window per key."""
    assert stored_as_scd_type == 2

    def query():
        import sitecustomize
        sitecustomize.BATCH[0] = True            # a window needs a batch read; the real flow works on the stream
        try:
            df = _REG[source]().drop(*except_column_list)
        finally:
            sitecustomize.BATCH[0] = False
        w = Window.partitionBy(*keys).orderBy(sequence_by)
        return df.withColumn("__START_AT", sequence_by).withColumn("__END_AT", F.lead(sequence_by).over(w))
    _REG[target] = query
    dp.materialized_view(query, name=target)


apply_changes = create_auto_cdc_flow


def read(name):
    if name in _REG and os.environ.get("INLINE_READS"):
        return _REG[name]()
    return SparkSession.active().read.table(name)


def read_stream(name):
    return SparkSession.active().readStream.table(name)
