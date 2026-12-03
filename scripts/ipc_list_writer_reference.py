#!/usr/bin/env python3
"""Validate scalar List IPC output with independent PyArrow and DuckDB-Wasm inputs."""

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


def pyarrow_fixture():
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
        field = pa.field(f"list_{index}", pa.list_(leaf), metadata={b"list": b"tag"})
        column = pa.ListArray.from_arrays(
            pa.array([0, 3, 5, 5], type=pa.int32()), pa.array(values, type=kind),
            type=field.type, mask=pa.array([False, True, False]),
        )
        columns.append(column)
        fields.append(field)
        if index == 0:
            # Mix field nodes with both a dictionary and an ordinary scalar.
            dictionary = pa.DictionaryArray.from_arrays(
                pa.array([0, None, 1], type=pa.uint8()), pa.array(["", "dict"]),
            )
            columns.extend([dictionary, pa.array([33, None, -19], type=pa.int32())])
            fields.extend([pa.field("dictionary", dictionary.type), pa.field("scalar", pa.int32())])
    schema = pa.schema(fields, metadata={b"schema": b"list"})
    batch = pa.RecordBatch.from_arrays(columns, schema=schema)
    batch.validate(full=True)
    return schema, [batch, batch.slice(1, 0)]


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


def verify_output(payload, file_format, schema, batches, *, has_footer_metadata=False):
    verify_framing(payload, file_format)
    opener = pa.ipc.open_file if file_format == "file" else pa.ipc.open_stream
    with opener(payload) as reader:
        if not reader.schema.equals(schema, check_metadata=True):
            raise ValueError(f"{file_format}: schema or metadata changed: {reader.schema}")
        for got, want in zip(reader.schema, schema, strict=True):
            if at.is_list(want.type) and not got.type.value_field.equals(
                    want.type.value_field, check_metadata=True):
                raise ValueError(f"{file_format}: child field changed: {got.type.value_field}")
        actual = ([reader.get_batch(i) for i in range(reader.num_record_batches)]
                  if file_format == "file" else list(reader))
        for got, want in zip(actual, batches, strict=True):
            got.validate(full=True)
            if not got.equals(want, check_metadata=True):
                raise ValueError(f"{file_format}: logical batch changed")
            for column, expected in zip(got.columns, want.columns, strict=True):
                if at.is_list(column.type):
                    offsets = expected.offsets.to_pylist()
                    if not offsets:
                        offsets = [0]
                    normalized = [value - offsets[0] for value in offsets]
                    physical = struct.unpack(f"<{len(normalized)}i", column.buffers()[1])
                    if column.offset != 0 or list(physical) != normalized:
                        raise ValueError(f"{file_format}: List offsets were not normalized")
                    child = expected.values.slice(offsets[0], normalized[-1])
                    if column.values.offset != 0 or not column.values.equals(child):
                        raise ValueError(f"{file_format}: wrong physical List child range")
                elif at.is_dictionary(column.type):
                    if not (column.indices.equals(expected.indices)
                            and column.dictionary.equals(expected.dictionary)):
                        raise ValueError(f"{file_format}: dictionary indices or values changed")
    if file_format == "file":
        (footer, _), _ = schema_tables(payload, "file")
        expected = [[b"footer".hex(), b"separate".hex()]] if has_footer_metadata else []
        if footer.metadata(footer.root(), 4) != expected:
            raise ValueError("file: footer metadata changed")


def verify(target, schema, batches, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-list-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        for source in ("file", "stream"):
            fixture = encode(source, schema, batches)
            for destination in ("file", "stream"):
                route = source if source == destination else f"{source}-to-{destination}"
                result = written_payload(invoke(command, "roundtrip", route, fixture))
                verify_output(result, destination, schema, batches,
                              has_footer_metadata=(source == destination == "file"))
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
    print(f"{target}: PyArrow List File/Stream and original DuckDB-Wasm List Stream passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    schema, batches = pyarrow_fixture()
    duckdb = load_payload(list_fixture=True)
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, schema, batches, duckdb)


if __name__ == "__main__":
    main()
