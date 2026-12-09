"""Stable identities for dataset contracts and canonical trading-day content."""

import hashlib
import json

import pyarrow as pa

from .market import FORMER_MINUTE_FIELDS, MINUTE_FIELDS, arrow_schema


def _contract_hash(body):
    return hashlib.sha256(
        json.dumps(
            {k: v for k, v in body.items() if k not in ("calendars", "instruments", "sessions")},
            sort_keys=True,
        ).encode()
    ).hexdigest()


def contract_hash(schema):
    return _contract_hash(schema.to_dict())


def readable_contract_hashes(schema, frequency):
    body = schema.to_dict()
    hashes = {_contract_hash(body)}
    # Historical daily packages signed the whole dataset, including its minute time column.
    # Recreate only that exact declaration. Minute files must match the current contract.
    if frequency == "1d" and "1m" in schema.frequencies:
        previous = body.copy()
        if schema.frequency_fields.get("1m") == MINUTE_FIELDS:
            previous["frequency_fields"] = schema.frequency_fields | {"1m": FORMER_MINUTE_FIELDS}
        if schema.fields == MINUTE_FIELDS:
            previous.update(fields=FORMER_MINUTE_FIELDS, primary_key=["instrument", "trading_time"])
        if previous != body:
            hashes.add(_contract_hash(previous))
    return hashes


def logical_digest(frame, schema):
    """A compression-independent digest of one canonical trading day's records."""
    table = (
        pa.Table.from_pandas(frame, schema=arrow_schema(schema), preserve_index=False)
        .replace_schema_metadata(None)
        .combine_chunks()
    )
    stream = pa.BufferOutputStream()
    with pa.ipc.new_stream(stream, table.schema) as writer:
        writer.write_table(table)
    return hashlib.sha256(stream.getvalue().to_pybytes()).hexdigest()
