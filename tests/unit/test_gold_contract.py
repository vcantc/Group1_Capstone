"""Contract tests for the Gold notebooks. They need no Spark: the notebooks are parsed as text.

They check that every Gold table and column the dashboard reads (directly and through the secure views gold.v_*) is
produced by the notebooks, and that the pipeline sources named in the bundle exist. The numbers themselves are proven
by 03_gold/02_gold_tests.py in the workspace.
"""
import ast
import json
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GOLD = os.path.join(ROOT, "03_gold")
DASHBOARD = os.path.join(GOLD, "dashboards", "Maven – Sales & Profit.lvdash.json")
NOTEBOOKS = [
    os.path.join(ROOT, "02_silver", "batch", "silver_batch.py"),
    os.path.join(ROOT, "02_silver", "streaming", "silver_kafka.py"),
    os.path.join(ROOT, "02_silver", "quality", "dq_metrics.py"),
    os.path.join(GOLD, "batch", "gold_batch.py"),
    os.path.join(GOLD, "realtime", "gold_realtime.py"),
    os.path.join(GOLD, "01_gold_governance.py"),
    os.path.join(GOLD, "02_gold_tests.py"),
]

# Columns the dashboard selects from a Gold table directly (not through a v_* view)
DASHBOARD_DIRECT = {
    "fact_online_orders": "order_id event_minute event_ts payment_method is_cancelled quantity order_amount store_key region_key product_key unit_price discount_amount",
    "fact_returns": "date_key product_key quantity return_value",
    "fact_sales": "date_key product_key quantity",
    "dim_product": "product_key product_name product_brand product_category is_current",
    "dim_store": "store_key store_name store_city is_current",
    "dim_region": "region_key sales_region is_current",
    "metric_definitions": "metric_name business_definition formula grain",
}


def read(path):
    with open(path, encoding="utf8") as f:
        return f.read()


def gold_tables():
    """name -> source text of the function that builds it, plus the helper functions it calls."""
    functions, tables = {}, {}
    for path in (os.path.join(GOLD, "batch", "gold_batch.py"), os.path.join(GOLD, "realtime", "gold_realtime.py")):
        text = read(path)
        for node in ast.parse(text).body:
            if isinstance(node, ast.FunctionDef):
                functions[node.name] = ast.get_source_segment(text, node)
                for deco in node.decorator_list:
                    if isinstance(deco, ast.Call) and getattr(deco.func, "attr", "") in ("table", "view"):
                        tables[[k.value.value for k in deco.keywords if k.arg == "name"][0]] = node.name
    out = {}
    for name, fn in tables.items():
        code = functions[fn]
        for helper, helper_code in functions.items():
            if helper != fn and re.search(r"\b%s\(" % helper, code):
                code += "\n" + helper_code
        out[name] = code
    return out


def secure_views():
    text = read(os.path.join(GOLD, "01_gold_governance.py"))
    namespace = {"G": "cat.gold"}
    for node in ast.parse(text).body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") in ("SALES", "VIEWS"):
            exec(compile(ast.Module([node], []), "governance", "exec"), namespace)
    return namespace["VIEWS"]


def has(code, column):
    return re.search(r"\b%s\b" % re.escape(column), code) is not None


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: os.path.basename(p))
def test_notebook_compiles(path):
    compile(read(path), path, "exec")


def test_dashboard_is_valid_json():
    assert json.loads(read(DASHBOARD))["datasets"]


def test_every_gold_object_of_the_dashboard_exists():
    tables = gold_tables()
    view_names = {v[0] for v in secure_views()}
    for name in set(re.findall(r"capstone_ws\.gold\.(\w+)", read(DASHBOARD))):
        assert name in (view_names if name.startswith("v_") else tables), name


def test_secure_views_only_use_columns_gold_produces():
    tables = gold_tables()
    for view, source, region, columns in secure_views():
        sources = re.findall(r"cat\.gold\.(\w+)", source)
        assert all(t in tables for t in sources), (view, sources)
        for expression, _, _ in columns:
            column = expression.split(".")[-1]
            if "." in expression:
                alias = expression.split(".")[0]
                candidates = [re.search(r"cat\.gold\.(\w+) %s\b" % alias, source).group(1)]
            else:
                candidates = sources
            assert any(has(tables[t], column) for t in candidates), (view, column)


def test_dashboard_columns_read_directly_exist():
    tables = gold_tables()
    for table, columns in DASHBOARD_DIRECT.items():
        for column in columns.split():
            assert has(tables[table], column), (table, column)


def test_bundle_points_at_existing_pipeline_sources():
    # paths are relative to resources/; the parked Silver file is written for the day it moves up from resources/later
    folder = os.path.join(ROOT, "resources")
    for name in ("resources/pipelines.yml", "resources/later/silver_pipelines.yml"):
        for path in re.findall(r"path: (\S+\.py)", read(os.path.join(ROOT, name))):
            assert os.path.isfile(os.path.normpath(os.path.join(folder, path))), (name, path)
