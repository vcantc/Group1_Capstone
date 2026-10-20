"""Shared Gold pipeline helpers: table names and table comments. No dlt import, so the test notebook can use it too.

Pipeline configuration `source_catalog` is required (no default): the catalog that holds the silver schema. Gold is
published into the pipeline's default catalog and schema (`gold`), normally the same catalog.
"""
from pyspark.sql import SparkSession

GOLD_PROPS = {"quality": "gold"}


def spark():
    return SparkSession.getActiveSession() or SparkSession.active()


def source_catalog():
    return spark().conf.get("source_catalog")


def silver_name(table):
    return f"{source_catalog()}.silver.{table}"


def silver(table):
    """Batch read of a Silver table. Gold reads only Silver; never Bronze or quarantine."""
    return spark().read.table(silver_name(table))


def gold_name(table):
    return f"{source_catalog()}.gold.{table}"


def describe(purpose, grain, source, keys="", extra=""):
    """Table comment: purpose, grain, keys, source and owner (the data dictionary reads it)."""
    parts = [f"Purpose: {purpose}", f"Grain: {grain}.", f"Keys: {keys}." if keys else "", f"Source: {source}.",
             "Owner: Gold team.", extra]
    return " ".join(p for p in parts if p)
