from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from fqdb.catalog.magnet import SCHEMA_VERSION

SCOPE = "xx/stock/forecast/1d"


def event_index():
    return {
        "schema_version": SCHEMA_VERSION,
        "name": "SYNTHETIC forecast events",
        "kind": "event",
        "fields": ["instrument", "event_date", "estimate"],
        "instrument_column": "instrument",
        "time_column": "event_date",
        "provided_range": {"start_date": "2025-03-01", "end_date": "2025-03-07"},
        "period_states": {"2025-03-04": "empty"},
    }


def event_file(path, observed):
    pq.write_table(pa.table({
        "instrument": ["SYNTHETIC-1", "SYNTHETIC-1"],
        "event_date": [date.fromisoformat(observed)] * 2,
        "estimate": [1.0, 2.0],
    }), path)
