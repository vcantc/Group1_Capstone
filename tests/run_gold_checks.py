"""Runs gold_checks.py against Gold tables that already exist on the Spark Connect server."""
import os, sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote(os.environ.get("SPARK_REMOTE", "sc://localhost:15002")).getOrCreate()
problems = []
def expect(c, m):
    if not c:
        problems.append(m); print("  FAIL:", m)
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "gold_checks.py")).read())
print("\nGOLD CHECKS:", "all passed" if not problems else f"{len(problems)} problem(s)")
