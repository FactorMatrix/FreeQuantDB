"""Stable identities for dataset contracts and canonical trading-day content."""

import hashlib

import pyarrow as pa

from ..backend.spring import manage
from .market import arrow_schema


def contract_hash(schema):
    return manage("schema.contract_hash", {"body": schema.to_dict()})


def readable_contract_hashes(schema, frequency):
    return set(manage("schema.readable_hashes", {"body": schema.to_dict(), "frequency": frequency}))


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
