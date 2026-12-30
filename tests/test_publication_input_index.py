import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.backend.repositories.metadata import Store
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.util import FQDBError


@pytest.mark.parametrize("frequency", ["1d", "1m"])
def test_csv_reads_once_and_day_index_preserves_mixed_parquet_bytes(data_root, monkeypatch, frequency):
    dates = ["2026-11-11", "2026-11-12", "2026-11-13"]
    sample = market_frame("stock", frequency, days=dates, n=2)
    proof = sample.attrs.get("trading_dates", sample.get("trading_date"))
    order = np.random.default_rng(8).permutation(len(sample))
    rows = sample.iloc[order].reset_index(drop=True)
    proof = [str(proof[int(i)]) for i in order]
    rows.attrs = {"trading_dates": proof}
    schema = market_schema("stock", days=dates, rows_per_day=2)
    outputs = []
    csv = data_root / "market.csv"
    parquet = data_root / "market.parquet"
    rows.to_csv(csv, index=False)
    pq.write_table(pa.Table.from_pandas(rows, preserve_index=False), parquet, row_group_size=4)
    read = pd.read_csv
    calls = []
    def chunks(path, **options):
        calls.append(path)
        return read(path, **(options | {"chunksize": 4}))
    monkeypatch.setattr(pd, "read_csv", chunks)
    for source in (rows, csv, parquet):
        store = Store(Config(data_root / f"consumer-{len(outputs)}").ensure().root)
        store.register(schema)
        entry, = Publisher(store).publish(f"{schema.id}/{frequency}", source, granularity="month", period="202611",
                                          trading_dates=proof if frequency == "1m" else None)["entries"]
        outputs.append((entry["info_hash"], entry["sha256"], entry["daily_sources"]))
    assert calls == [csv]
    assert outputs[0] == outputs[1] == outputs[2]


def test_csv_trading_day_proof_mismatch_does_not_publish(data_root):
    schema = market_schema("stock", days=["2026-11-11"])
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    path = data_root / "market.csv"
    market_frame("stock", "1m", days=["2026-11-11"]).to_csv(path, index=False)
    with pytest.raises(FQDBError, match="proof length does not match CSV rows"):
        Publisher(store).publish(f"{schema.id}/1m", path, trading_dates=[])
    assert not store.entries()
