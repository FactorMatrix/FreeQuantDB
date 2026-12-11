"""Raw table decoders for the Java publication input index."""

from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..backend.spring import manage, wait_native_job
from ..catalog.models import period_bounds
from ..schema.trading_days import MINUTE_DAY_INDEX
from ..validation.quality import validate


def _proof_kind(proof):
    if isinstance(proof, dict):
        return "groups"
    if isinstance(proof, (list, tuple)):
        return "rows"
    return "none" if proof is None else "provided"


def index_source(format, frequency, proof, period, *, embedded=True):
    return manage("publication.index_source", {
        "format": format, "frequency": frequency, "proof": _proof_kind(proof), "period": period, "embedded": embedded,
    })


def _sliced(table, spans, offset=0):
    """Apply ordered physical slices supplied by Java to a raw table or DataFrame."""
    ends = spans["first"] + spans["count"]
    left = np.searchsorted(ends, offset, side="right")
    right = np.searchsorted(spans["first"], offset + len(table), side="left")
    if left >= right:
        return None
    starts = np.maximum(spans["first"][left:right], offset) - offset
    counts = np.minimum(ends[left:right], offset + len(table)) - starts - offset
    if len(counts) == 1:
        start, count = int(starts[0]), int(counts[0])
        return table.iloc[start:start + count] if isinstance(table, pd.DataFrame) else table.slice(start, count)
    if (counts == 1).all():
        positions = starts
    else:
        prefix = np.cumsum(counts) - counts
        positions = np.repeat(starts - prefix, counts) + np.arange(counts.sum())
    return table.iloc[positions] if isinstance(table, pd.DataFrame) else table.take(pa.array(positions))


def _marker_stream(path, batches):
    schema = pa.schema([("date", pa.string()), ("end", pa.int32())])
    with pa.OSFile(str(path), "wb") as output, pa.ipc.new_stream(output, schema) as stream:
        for values in batches:
            column = values if isinstance(values, pa.Array) else pa.array(values, from_pandas=True)
            runs = pc.run_end_encode(pc.cast(column, pa.string()), run_end_type=pa.int32())
            stream.write_batch(pa.record_batch([runs.values, runs.run_ends], schema=schema))


def frames_by_day(source, schema, frequency, proof=None, period=None, *, staging):
    """The codec decodes each original CSV block once. Java selects every physical trading-day slice."""
    root = Path(staging).parents[1]
    with TemporaryDirectory(dir=staging, prefix="market-input-") as temporary:
        directory = Path(temporary)
        frame = source if isinstance(source, pd.DataFrame) else None
        kind = "frame" if frame is not None else "csv" if Path(source).suffix.lower() == ".csv" else "parquet"
        if kind == "frame" and proof is None:
            proof = frame.attrs.get("trading_dates")
        request = {"directory": str(directory), "format": kind, "frequency": frequency, "period": period,
                   "proof": _proof_kind(proof), "embedded": True}
        sizes = []
        markers = directory / "markers.arrow"
        parquet = None
        try:
            if kind == "frame":
                if index_source(kind, frequency, proof, period) == "period":
                    proof = [period_bounds("day", period)[0]] * len(frame)
                frame = validate(frame, schema, frequency=frequency, trading_dates=proof, root=root)
                labels = frame["trading_date"] if frequency == "1d" else frame.attrs["trading_dates"]
                _marker_stream(markers, (labels[i:i + 65536] for i in range(0, len(frame), 65536)))
                frame.attrs.clear()
                sizes.append(len(frame))
            elif kind == "csv":
                mode = index_source(kind, frequency, proof, period)

                def decode_csv():
                    for i, chunk in enumerate(pd.read_csv(source, chunksize=65536, dtype={"instrument": "string"})):
                        table = pa.Table.from_pandas(chunk, preserve_index=False)
                        with pa.OSFile(str(directory / f"block-{i}.arrow"), "wb") as fp, pa.ipc.new_stream(fp, table.schema) as writer:
                            writer.write_table(table)
                        sizes.append(len(chunk))
                        if mode == "column":
                            yield pd.to_datetime(chunk.trading_date).dt.date
                _marker_stream(markers, decode_csv())
                if isinstance(proof, (list, tuple)):
                    request["proof_count"] = len(proof)
            else:
                parquet = pq.ParquetFile(source)
                sizes = [parquet.metadata.row_group(i).num_rows for i in range(parquet.num_row_groups)]
                embedded = (parquet.metadata.metadata or {}).get(MINUTE_DAY_INDEX)
                request.update(embedded=embedded is not None,
                               embedded_index=embedded.decode() if embedded is not None else None)
                mode = index_source(kind, frequency, proof, period, embedded=embedded is not None)
                if mode == "column":
                    _marker_stream(markers, (b.column(0) for b in parquet.iter_batches(columns=["trading_date"])))
                elif mode == "groups":
                    request["group_proof"] = {str(day): groups for day, groups in proof.items()}
            if kind != "frame" and mode == "rows":
                _marker_stream(markers, (list(map(str, proof[i:i + 65536])) for i in range(0, len(proof), 65536)))
            days = wait_native_job("publication.input_index", request | {"sizes": sizes})["days"]
            for day in days:
                spans = np.fromfile(directory / f"selection-{day}.bin",
                                    dtype=[("group", ">i4"), ("first", ">i8"), ("count", ">i8")])
                chunks = []
                cuts = np.flatnonzero(spans["group"][1:] != spans["group"][:-1]) + 1
                for group in np.split(spans, cuts):
                    i = int(group[0]["group"])
                    if frame is not None:
                        chunks.append(_sliced(frame, group))
                    elif parquet is not None:
                        offset = 0
                        for batch in parquet.iter_batches(row_groups=[i], batch_size=65536):
                            part = _sliced(pa.Table.from_batches([batch]), group, offset)
                            if part is not None:
                                chunks.append(part.to_pandas())
                            offset += len(batch)
                    else:
                        with pa.memory_map(str(directory / f"block-{i}.arrow")) as fp, pa.ipc.open_stream(fp) as reader:
                            chunks.append(_sliced(reader.read_all(), group).to_pandas())
                part = chunks[0] if len(chunks) == 1 else pd.concat(chunks, ignore_index=True)
                if frame is None:
                    part = validate(part, schema, day, frequency=frequency, trading_dates=[day] * len(part), root=root)
                else:
                    part.attrs = {"trading_dates": [day] * len(part)}
                yield day, part
        finally:
            if parquet is not None:
                parquet.close()
