#!/usr/bin/env python3
"""Validate scalar List and LargeList IPC output with independent Arrow producers."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import types as at

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_schema import schema_tables
from ipc_writer_reference import verify_framing
from typed_array_reference import build_probe


def list_array(leaf, values, offsets, mask, *, large):
    array, kind, offset_type = ((pa.LargeListArray, pa.large_list, pa.int64())
                                if large else (pa.ListArray, pa.list_, pa.int32()))
    return array.from_arrays(pa.array(offsets, type=offset_type), values, type=kind(leaf),
                             mask=None if mask is None else pa.array(mask))


def pyarrow_fixture(*, large=False):
    # Every List has a null parent with a nonempty child segment, an empty
    # list, and a populated list. Child names and metadata vary by field.
    children = [
        (pa.int64(), [9007199254740993, None, -1, 777, 888], True),
        (pa.string(), ["日本語", None, "", "hidden", "隠す"], True),
        (pa.bool_(), [True, None, False, False, True], True),
        (pa.null(), [None] * 5, True),
        (pa.large_binary(), [b"", b"\xff", b"\0", b"x", b"hidden"], False),
    ]
    columns = []
    fields = []
    for index, (kind, values, nullable) in enumerate(children):
        leaf = pa.field(f"member_{index}", kind, nullable, metadata={b"leaf": b"", b"\xff": b"\0"})
        parent_nullable = not large or nullable
        column = list_array(leaf, pa.array(values, type=kind), [0, 3, 5, 5],
                            [False, True, False] if parent_nullable else None, large=large)
        field = pa.field(f"list_{index}", column.type, nullable=parent_nullable,
                         metadata={b"list": b"tag"})
        columns.append(column)
        fields.append(field)
        if index == 0:
            # Mix field nodes with both a dictionary and an ordinary scalar.
            # The Int64 dictionary also exercises the preflighted writer path.
            contents = (pa.array([0, 9007199254740993], type=pa.int64())
                        if large else pa.array(["", "dict"]))
            dictionary = pa.DictionaryArray.from_arrays(
                pa.array([0, None, 1], type=pa.uint8()), contents,
            )
            columns.extend([dictionary, pa.array([33, None, -19], type=pa.int32())])
            fields.extend([pa.field("dictionary", dictionary.type), pa.field("scalar", pa.int32())])
    schema = pa.schema(fields, metadata={b"schema": b"list"})
    batch = pa.RecordBatch.from_arrays(columns, schema=schema)
    batch.validate(full=True)
    return schema, [batch, batch.slice(1, 0)]


def direct_large_list_fixture():
    leaf = pa.field("item", pa.string(), metadata={b"leaf": b"\xff\0"})
    values = pa.array(["日本語", None, "hidden list " * 20, "another hidden", "", "tail"])
    column = list_array(leaf, values, [0, 2, 4, 4, 6], [False, True, False, False], large=True)
    schema = pa.schema([pa.field("items", column.type, metadata={b"parent": b"list"})],
                       metadata={b"schema": b""})
    batch = pa.RecordBatch.from_arrays([column], schema=schema)
    return schema, [batch, batch.slice(2, 0)]


def encode(file_format, schema, batches):
    sink = pa.BufferOutputStream()
    if file_format == "file":
        writer = pa.ipc.new_file(sink, schema, metadata={b"footer": b"separate"})
    else:
        writer = pa.ipc.new_stream(sink, schema)
    with writer:
        for batch in batches:
            writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def is_list(kind):
    return at.is_list(kind) or at.is_large_list(kind)


def verify_output(payload, file_format, schema, batches, *, footer_metadata=()):
    verify_framing(payload, file_format)
    tables = schema_tables(payload, file_format)
    for buf, table in tables:
        for field, expected in zip(buf.vector(table, 1), schema, strict=True):
            if at.is_large_list(expected.type) and buf.unpack("<B", buf.slot(field, 2)) != 21:
                raise ValueError(f"{file_format}: wrong LargeList type tag")
    opener = pa.ipc.open_file if file_format == "file" else pa.ipc.open_stream
    with opener(payload) as reader:
        if not reader.schema.equals(schema, check_metadata=True):
            raise ValueError(f"{file_format}: schema or metadata changed: {reader.schema}")
        for got, want in zip(reader.schema, schema, strict=True):
            if is_list(want.type) and not got.type.value_field.equals(
                    want.type.value_field, check_metadata=True):
                raise ValueError(f"{file_format}: child field changed: {got.type.value_field}")
        actual = ([reader.get_batch(i) for i in range(reader.num_record_batches)]
                  if file_format == "file" else list(reader))
        for got, want in zip(actual, batches, strict=True):
            got.validate(full=True)
            if not got.equals(want, check_metadata=True):
                raise ValueError(f"{file_format}: logical batch changed")
            for column, expected in zip(got.columns, want.columns, strict=True):
                if is_list(column.type):
                    offsets = expected.offsets.to_pylist()
                    if not offsets:
                        offsets = [0]
                    normalized = [value - offsets[0] for value in offsets]
                    code = "q" if at.is_large_list(column.type) else "i"
                    raw_offsets = struct.pack(f"<{len(normalized)}{code}", *normalized)
                    if column.offset != 0 or column.buffers()[1].to_pybytes() != raw_offsets:
                        raise ValueError(f"{file_format}: List offsets were not normalized")
                    child = expected.values.slice(offsets[0], normalized[-1])
                    if column.values.offset != 0 or not column.values.equals(child):
                        raise ValueError(f"{file_format}: wrong physical List child range")
                elif at.is_dictionary(column.type):
                    if not (column.indices.equals(expected.indices)
                            and column.dictionary.equals(expected.dictionary)):
                        raise ValueError(f"{file_format}: dictionary indices or values changed")
    if file_format == "file":
        (footer, _), _ = tables
        expected = [[key.hex(), value.hex()] for key, value in footer_metadata]
        if footer.metadata(footer.root(), 4) != expected:
            raise ValueError("file: footer metadata changed")


def verify_routes(command, schema, batches):
    for source in ("file", "stream"):
        fixture = encode(source, schema, batches)
        for destination in ("file", "stream"):
            route = source if source == destination else f"{source}-to-{destination}"
            result = written_payload(invoke(command, "roundtrip", route, fixture))
            footer = [(b"footer", b"separate")] if source == destination == "file" else []
            verify_output(result, destination, schema, batches, footer_metadata=footer)


def verify(target, schema, batches, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-list-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        verify_routes(command, schema, batches)
        verify_routes(command, *pyarrow_fixture(large=True))
        direct_schema, direct_batches = direct_large_list_fixture()
        verify_routes(command, direct_schema, [])
        for file_format, name in (("file", "file-large-list-utf8"), ("stream", "large-list-utf8")):
            result = written_payload(invoke(command, "write", name))
            footer = [(b"footer", b"\xff\0"), (b"footer", b"")] if file_format == "file" else []
            verify_output(result, file_format, direct_schema, direct_batches, footer_metadata=footer)
        # These expectations follow list.sql and DuckDB's field naming.
        duck_schema = pa.schema([
            pa.field("label", pa.string()), pa.field("entries", pa.list_(pa.field("l", pa.int64()))),
        ])
        duck_batch = pa.RecordBatch.from_arrays([
            pa.array(["recent", "empty", "unknown"]),
            pa.array([[9007199254740993, None, -1], [], None], type=duck_schema[1].type),
        ], schema=duck_schema)
        verify_output(duckdb, "stream", duck_schema, [duck_batch])
        for destination, route in (("stream", "stream"), ("file", "stream-to-file")):
            result = written_payload(invoke(command, "roundtrip", route, duckdb))
            verify_output(result, destination, duck_schema, [duck_batch])
        health_check(command)
    print(f"{target}: PyArrow List/LargeList File/Stream, direct LargeList output, "
          "and original DuckDB-Wasm List Stream passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    schema, batches = pyarrow_fixture()
    duckdb = load_payload(fixture="list")
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, schema, batches, duckdb)


if __name__ == "__main__":
    main()
