"""Local Spark session for the unit tests. Silver's rules.py imports `dlt`, which only exists on Databricks, so a stub is used."""
import os
import sys
import types

import pytest
from pyspark.sql import SparkSession

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [os.path.join(ROOT, "03_gold"), os.path.join(ROOT, "02_silver")]
stub = types.ModuleType("dlt")
stub.table = stub.view = stub.expect_all_or_fail = lambda *a, **k: (lambda f: f)
sys.modules.setdefault("dlt", stub)


# model.py builds Column objects when imported (the DIMENSIONS spec), which classic PySpark only allows with a session
SESSION = (SparkSession.builder.master("local[1]").appName("unit-tests")
           .config("spark.sql.shuffle.partitions", "1").getOrCreate())   # session zone = machine zone, like Python datetimes


@pytest.fixture(scope="session")
def spark():
    yield SESSION
    SESSION.stop()
