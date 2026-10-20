"""Gold transformations as plain DataFrame functions (no dlt import), shared by the Gold pipelines and the unit tests.

Dimensions are SCD Type 2: every version has effective_from, effective_to (end exclusive) and is_current. A fact takes the
version that was valid on its event date (as_of). Surrogate keys are xxhash64 hashes, so a rebuild gives the same keys.
Every dimension has one UNKNOWN row with key -1, so a fact never loses a row to a missing key.
Measures are signed by quantity: an ORDER_CANCELLED line has a negative quantity and reduces every total.
Money columns are DECIMAL(18,2); ratios (margin, growth, return rate) are DECIMAL(10,4) fractions (0.25 = 25%).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType

UNKNOWN_KEY = -1
FIRST_FROM = "1900-01-01"   # a key's first version explains all earlier facts (initial load); see gold-plan.md
OPEN_END = "9999-12-31"


# ----------------------------------------------------------------------------- small helpers
def key(*cols):
    """Surrogate key from the business key columns."""
    return F.xxhash64(*[F.col(c) if isinstance(c, str) else c for c in cols])


def date_key(c):
    """INT yyyymmdd for a DATE or TIMESTAMP column; -1 when it is NULL."""
    c = F.col(c) if isinstance(c, str) else c
    return F.coalesce(F.date_format(c, "yyyyMMdd").cast("int"), F.lit(UNKNOWN_KEY))


def money(c):
    return c.cast("decimal(18,2)")


def ratio(num, den):
    """num / den as a DECIMAL(10,4) fraction; NULL when den is 0 or NULL."""
    num, den = (F.col(x) if isinstance(x, str) else x for x in (num, den))
    return F.when(den != 0, num / den).cast("decimal(10,4)")


def with_unknown(df, key_col, **values):
    """Adds the UNKNOWN row: key -1, string columns 'UNKNOWN', other columns NULL unless given in values."""
    schema = StructType([StructField(f.name, f.dataType, True) for f in df.schema.fields])
    row = {f.name: ("UNKNOWN" if f.dataType.simpleString() == "string" else None) for f in schema.fields}
    row.update({key_col: UNKNOWN_KEY, **values})
    unknown = df.sparkSession.createDataFrame([tuple(row[f.name] for f in schema.fields)], schema)
    return df.unionByName(unknown)


def lookup(df, dim, left_col, dim_col, take):
    """Left join on a surrogate key. take = {dim column: output name}; *_key outputs become -1 when there is no match."""
    picked = dim.where(F.col(dim_col).isNotNull()).select(F.col(dim_col).alias("_lk_id"), *[F.col(c).alias(f"_lk_{c}") for c in take])
    out = df.join(F.broadcast(picked), F.col(left_col) == F.col("_lk_id"), "left")
    for c, name in take.items():
        v = F.col(f"_lk_{c}")
        out = out.withColumn(name, F.coalesce(v, F.lit(UNKNOWN_KEY)) if name.endswith("_key") else v)
    return out.drop("_lk_id", *[f"_lk_{c}" for c in take])


def as_of(df, dim, id_col, date_col, take, dim_id=None):
    """Left join to the dimension version valid on date_col (effective_to exclusive).

    take = {dim column: output name}; *_key outputs become -1 when no version matches. dim_id = business key column
    of the dimension when its name differs from id_col."""
    d = dim.where(F.col(dim_id or id_col).isNotNull()).select(
        F.col(dim_id or id_col).alias("_d_id"), F.col("effective_from").alias("_d_from"), F.col("effective_to").alias("_d_to"),
        *[F.col(c).alias(f"_d_{c}") for c in take])
    cond = (F.col(id_col) == F.col("_d_id")) & (F.col(date_col) >= F.col("_d_from")) & (F.col(date_col) < F.col("_d_to"))
    out = df.join(F.broadcast(d), cond, "left")
    for c, name in take.items():
        v = F.col(f"_d_{c}")
        out = out.withColumn(name, F.coalesce(v, F.lit(UNKNOWN_KEY)) if name.endswith("_key") else v)
    return out.drop("_d_id", "_d_from", "_d_to", *[f"_d_{c}" for c in take])

