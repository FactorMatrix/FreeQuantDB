"""Stable identities for dataset contracts and canonical trading-day content."""

import hashlib
import struct

import pyarrow as pa

from ..backend.spring import manage
from .market import arrow_schema


def contract_hash(schema):
    return manage("schema.contract_hash", {"body": schema.to_dict()})


def readable_contract_hashes(schema, frequency):
    return set(manage("schema.readable_hashes", {"body": schema.to_dict(), "frequency": frequency}))


def canonical_table(frame, schema):
    """Build a single-chunk Arrow table without uncompacted slice tails in string buffers."""
    physical = schema if isinstance(schema, pa.Schema) else arrow_schema(schema)
    table = (
        pa.Table.from_pandas(frame, schema=physical, preserve_index=False)
        .replace_schema_metadata(None)
        .combine_chunks()
    )
    columns = []
    changed = False
    for column in table.columns:
        array = column.chunk(0) if column.num_chunks else pa.array([], type=column.type)
        if pa.types.is_string(array.type) and len(array) > 0:
            buffers = array.buffers()
            offsets, data = buffers[1], buffers[2]
            first = struct.unpack_from("<i", offsets, array.offset * 4)[0]
            last = struct.unpack_from("<i", offsets, (array.offset + len(array)) * 4)[0]
            data_len = 0 if data is None else len(data)
            if array.offset == 0 and first == 0 and array.null_count == 0 and buffers[0] is None and data_len == last:
                columns.append(array)
                continue
            if array.offset == 0 and first == 0 and array.null_count == 0:
                trimmed = None if data is None and last == 0 else data.slice(0, last)
                array = pa.Array.from_buffers(
                    array.type, len(array), [None, offsets.slice(0, (len(array) + 1) * 4), trimmed], null_count=0
                )
            else:
                array = pa.array(array.to_pylist(), type=array.type)
            changed = True
        elif array.null_count == 0 and array.buffers()[0] is not None:
            buffers = list(array.buffers())
            buffers[0] = None
            array = pa.Array.from_buffers(array.type, len(array), buffers, null_count=0, offset=array.offset)
            changed = True
        columns.append(array)
    return pa.Table.from_arrays(columns, schema=table.schema) if changed else table


def logical_digest(frame, schema):
    """A compression-independent digest of one canonical trading day's records."""
    table = canonical_table(frame, schema)
    stream = pa.BufferOutputStream()
    with pa.ipc.new_stream(stream, table.schema) as writer:
        writer.write_table(table)
    return hashlib.sha256(stream.getvalue().to_pybytes()).hexdigest()
