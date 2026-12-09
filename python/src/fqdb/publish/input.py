"""Read and validate trading days from supported local publication inputs."""

from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from ..backend.spring import manage
from ..catalog.models import period_bounds
from ..schema.trading_days import minute_day_groups
from ..util import FQDBError
from ..validation.quality import validate


def index_source(format, frequency, proof, period, *, embedded=True):
    if isinstance(proof, dict):
        kind = "groups"
    elif isinstance(proof, (list, tuple)):
        kind = "rows"
    else:
        kind = "none" if proof is None else "provided"
    return manage("publication.index_source", {
        "format": format, "frequency": frequency, "proof": kind, "period": period, "embedded": embedded,
    })


def frames_by_day(source, schema, frequency, proof=None, period=None):
    """Stream validated trading days, preserving their explicit source dates."""
    if isinstance(source, pd.DataFrame):
        yield from _dataframe_days(source, schema, frequency, proof, period)
        return
    path = Path(source)
    reader = _csv_days if path.suffix.lower() == ".csv" else _parquet_days
    yield from reader(path, schema, frequency, proof, period)


def _dataframe_days(source, schema, frequency, proof, period):
    frame = source
    proof = proof if proof is not None else frame.attrs.get("trading_dates")
    if index_source("frame", frequency, proof, period) == "period":
        proof = [period_bounds("day", period)[0]] * len(frame)
    normalized = validate(frame, schema, frequency=frequency, trading_dates=proof)
    dates = (
        list(normalized.trading_date.astype(str)) if frequency == "1d" else normalized.attrs["trading_dates"]
    )
    labels = pd.Series(dates, index=normalized.index)
    for d in sorted(set(dates)):
        part = normalized.loc[labels.eq(d)].copy()
        part.attrs["trading_dates"] = [d] * len(part)
        yield d, part


def _csv_days(source, schema, frequency, proof, period):
    # The CSV reader is bounded too. A period is rescanned by day instead of
    # collecting a year of price rows in a giant DataFrame.
    labels, total = set(), 0
    mode = index_source("csv", frequency, proof, period)
    for chunk in pd.read_csv(source, chunksize=65536, dtype={"instrument": "string"}):
        if mode == "column":
            days = pd.to_datetime(chunk.trading_date).dt.date.astype(str).tolist()
        elif mode == "rows":
            days = list(proof[total : total + len(chunk)])
        else:
            days = [period_bounds("day", period)[0]] * len(chunk)
        if len(days) != len(chunk):
            raise FQDBError("Trading-day proof length does not match CSV rows")
        labels.update(str(d) for d in days)
        total += len(chunk)
    if isinstance(proof, (list, tuple)) and len(proof) != total:
        raise FQDBError("Trading-day proof length does not match CSV rows")
    for d in sorted(labels):
        chunks, position = [], 0
        for chunk in pd.read_csv(source, chunksize=65536, dtype={"instrument": "string"}):
            dates = (
                pd.to_datetime(chunk.trading_date).dt.date.astype(str).tolist()
                if frequency == "1d"
                else list(proof[position : position + len(chunk)])
                if isinstance(proof, (list, tuple))
                else [d] * len(chunk)
            )
            position += len(chunk)
            selected = chunk.loc[pd.Series(dates, index=chunk.index).astype(str).eq(d)]
            if not selected.empty:
                chunks.append(selected)
        if chunks:
            part = pd.concat(chunks, ignore_index=True)
            yield d, validate(part, schema, d, frequency=frequency, trading_dates=[d] * len(part))


def _parquet_days(source, schema, frequency, proof, period):
    parquet = pq.ParquetFile(source)
    groups = {}
    masks = {}
    mode = index_source("parquet", frequency, proof, period)
    if mode == "groups":
        flattened = [g for indices in proof.values() for g in indices]
        if sorted(flattened) != list(range(parquet.num_row_groups)):
            raise FQDBError("External trading-day index must cover every input row group exactly once")
        groups = {str(d): list(indices) for d, indices in proof.items()}
    elif mode == "column":
        for i in range(parquet.num_row_groups):
            labels = set()
            for batch in parquet.iter_batches(row_groups=[i], columns=["trading_date"], batch_size=65536):
                labels.update(str(v) for v in batch.column(0).to_pylist())
            for d in labels:
                groups.setdefault(d, []).append(i)
    elif mode == "rows":
        position = 0
        for i in range(parquet.num_row_groups):
            count = parquet.metadata.row_group(i).num_rows
            labels = [str(d) for d in proof[position : position + count]]
            if len(labels) != count:
                raise FQDBError("Trading-day proof length does not match Parquet rows")
            for d in set(labels):
                groups.setdefault(d, []).append(i)
                masks[(d, i)] = [v == d for v in labels]
            position += count
        if position != len(proof):
            raise FQDBError("Trading-day proof length does not match Parquet rows")
    else:
        groups = minute_day_groups(parquet)
        if groups is None:
            index_source("parquet", frequency, proof, period, embedded=False)
            groups = {period_bounds("day", period)[0]: list(range(parquet.num_row_groups))}
    for d, indices in sorted(groups.items()):
        chunks = []
        for i in indices:
            position = 0
            for batch in parquet.iter_batches(row_groups=[i], batch_size=65536):
                chunk = batch.to_pandas()
                if (d, i) in masks:
                    chunk = chunk.loc[masks[(d, i)][position : position + len(chunk)]]
                elif frequency == "1d" and not isinstance(proof, dict):
                    chunk = chunk.loc[chunk.trading_date.astype(str).eq(d)]
                position += batch.num_rows
                if not chunk.empty:
                    chunks.append(chunk)
        if not chunks:
            raise FQDBError(f"External trading-day index contains no rows: {d}")
        part = pd.concat(chunks, ignore_index=True) if len(chunks) > 1 else chunks[0]
        yield d, validate(part, schema, d, frequency=frequency, trading_dates=[d] * len(part))
