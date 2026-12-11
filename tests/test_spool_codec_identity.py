"""Reorganizing the publication spool must preserve the original Parquet and daily IPC identities."""

from hashlib import file_digest

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.demo import market_frame, market_schema
from fqdb.publish.spool import ParquetSpool
from fqdb.schema.digest import logical_digest
from fqdb.schema.market import arrow_schema
from fqdb.schema.trading_days import MINUTE_DAY_INDEX, encode_minute_day_groups


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


@pytest.mark.parametrize(("asset", "frequency"), [("index", "1d"), ("future", "1m")])
def test_spool_keeps_recipe_bytes_with_original_codecs(data_root, asset, frequency):
    days = ["2026-11-17", "2026-11-18"]
    options = {"night": asset == "future", "n": 3}
    schema = market_schema(asset, days=days, frequency=frequency).for_frequency(frequency)
    frames = [
        (day, market_frame(asset, frequency, days=[day], **options)
         .sort_values(schema.primary_key).reset_index(drop=True))
        for day in days
    ]
    if frequency == "1d":
        frames[0][1].loc[0, ["open", "volume", "prev_close"]] = float("nan")
    physical = arrow_schema(schema)
    expected = data_root / "SYNTHETIC-recipe.parquet"
    groups = {day: [] for day in days}
    if frequency == "1d":
        parts = [(day, values) for day, values in frames]
    else:
        parts = sorted(
            (symbol, values.datetime.iloc[0], day, values)
            for day, frame in frames for symbol, values in frame.groupby("instrument")
        )
        parts = [(day, values) for _, _, day, values in parts]
    with pq.ParquetWriter(
        expected, physical, version="2.6", data_page_version="1.0", compression="zstd",
        compression_level=1, use_dictionary=True, write_statistics=True, write_batch_size=1024,
        data_page_size=1024 * 1024, dictionary_pagesize_limit=1024 * 1024, store_schema=True,
    ) as writer:
        for index, (day, values) in enumerate(parts):
            groups[day].append(index)
            table = pa.Table.from_pandas(values, schema=physical, preserve_index=False).replace_schema_metadata(None)
            writer.write_table(table, row_group_size=1024 * 1024)
        if frequency == "1m":
            writer.add_key_value_metadata({MINUTE_DAY_INDEX: encode_minute_day_groups(groups)})
    staging = data_root / "SYNTHETIC-spool"
    staging.mkdir()
    actual = staging / expected.name
    summary = ParquetSpool(schema).write(actual, frames)
    assert sha(actual) == sha(expected)
    assert summary.groups == groups
    assert summary.digests == {day: logical_digest(values, schema) for day, values in frames}
    assert summary.counts == {day: values.instrument.value_counts().to_dict() for day, values in frames}
    assert summary.rows == sum(len(values) for _, values in frames)
