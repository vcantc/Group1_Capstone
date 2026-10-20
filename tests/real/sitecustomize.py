"""Test-only: the Bronze Kafka tables are plain parquet here, which Spark cannot stream from by table name, so
readStream.table("...bronze_<kafka table>") is redirected to the parquet folder. All Silver code is unchanged."""
import glob
import os

BATCH = [False]   # set by real/dlt.py while the AUTO CDC stand-in evaluates its source: streams are read as batch

path = os.environ.get("SILVER_TEST_STREAM_ROOT")
if path:
    import pyarrow.parquet as pq
    from pyspark.sql.connect.streaming.readwriter import DataStreamReader

    _TYPES = {"string": "string", "large_string": "string", "int32": "int", "int64": "bigint", "double": "double",
              "float": "float", "bool": "boolean"}

    def _ddl(d):
        out = []
        for fld in pq.read_schema(sorted(glob.glob(f"{d}/*.parquet"))[0]):
            t = str(fld.type)
            t = "timestamp" if t.startswith("timestamp") else t.replace("128", "") if t.startswith("decimal") else \
                "date" if t.startswith("date") else _TYPES[t]
            out.append(f"`{fld.name}` {t}")
        return ", ".join(out)

    _orig = DataStreamReader.table

    def _table(self, tableName):
        from pyspark.sql import SparkSession
        short = tableName.split(".")[-1]
        d = f"{path}/{short}"
        batch = BATCH[0] or os.environ.get("STREAM_AS_BATCH")   # batch: AUTO CDC is emulated on a batch read (see real/dlt.py)
        if os.path.isdir(d):
            return SparkSession.active().read.parquet(d) if batch else self.schema(_ddl(d)).parquet(d)
        if batch:
            return SparkSession.active().read.table(tableName)
        return _orig(self, tableName)

    DataStreamReader.table = _table

if os.environ.get("ALLOW_ANALYSIS_IN_QUERY"):
    # Test-only: the open-source engine forbids df.schema / createDataFrame inside a query function; Databricks allows them.
    from contextlib import contextmanager
    import pyspark.pipelines.spark_connect_graph_element_registry as _reg

    @contextmanager
    def _allow():
        yield

    _reg.block_spark_connect_execution_and_analysis = _allow
