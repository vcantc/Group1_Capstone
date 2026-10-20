"""Gold batch, part 1 (pipeline gold_batch, with gold_facts.py and gold_aggregates.py): the dimensions, all materialized views.

The SCD Type 2 history is built in Silver (AUTO CDC). Each dimension adds the surrogate key, effective_from / effective_to /
is_current and the UNKNOWN row to its Silver table. dim_date comes from silver.calendar.
Pipeline settings: root folder 03_gold, source folder batch/, default schema gold, configuration source_catalog.
"""
import os
import sys

try:  # lets the pipeline import model.py and gold_config.py from the parent folder
    _here = os.path.dirname(os.path.abspath(__file__))
    for _p in (_here, os.path.dirname(_here)):
        if _p not in sys.path:
            sys.path.append(_p)
except NameError:
    pass

import dlt

import model as T
from gold_config import GOLD_PROPS, describe, silver


@dlt.table(name="dim_date", table_properties=GOLD_PROPS,
           comment=describe("Calendar attributes for every day.", "one row per date", "silver.calendar",
                            "date_key INT yyyymmdd (-1 = UNKNOWN)"))
def dim_date():
    return T.dim_date(silver("calendar"))


def scd2_dimension(dim, spec):
    """Registers materialized view `dim` from its Silver SCD2 table. spec is an entry of T.DIMENSIONS."""
    key = dim.removeprefix("dim_") + "_key"

    @dlt.table(name=dim, table_properties=GOLD_PROPS,
               comment=describe(spec["about"], f"one row per {spec['id']} version", f"silver.{spec['silver']}",
                                f"{key} = xxhash64({spec['id']}, version start), business key {spec['id']}",
                                "Facts join the version valid on the event date (effective_from <= date < effective_to)."))
    def dimension():
        return T.scd2_dim(silver(spec["silver"]), key, spec["id"], spec["columns"], **spec.get("unknown", {}))


for _dim, _spec in T.DIMENSIONS.items():
    scd2_dimension(_dim, _spec)
