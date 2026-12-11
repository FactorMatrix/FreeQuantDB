"""Stable identities for dataset contracts and canonical trading-day content."""

import hashlib
import json

import pyarrow as pa

from ..backend.query_rules import minute_contract_view
from .market import arrow_schema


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
    historical = minute_contract_view(body, hash_for=frequency)
    if historical is not body:
        hashes.add(_contract_hash(historical))
    if frequency == "1d" and schema.asset == "index" and "1m" in body["frequencies"]:
        # Existing daily archives may have signed the registry before it offered index minutes.
        hashes.add(_contract_hash(body | {
            "frequencies": [item for item in body["frequencies"] if item != "1m"],
            "frequency_fields": {key: value for key, value in body["frequency_fields"].items() if key != "1m"},
        }))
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
