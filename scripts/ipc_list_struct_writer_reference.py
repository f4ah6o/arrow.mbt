#!/usr/bin/env python3
"""Check List<Struct<scalar>> with pinned PyArrow and raw DuckDB-Wasm IPC."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_schema import wire_schema
from ipc_struct_writer_reference import encode, verify_output
from typed_array_reference import build_probe


def pyarrow_fixture():
    code = pa.field("コード", pa.int8(), metadata=pa.KeyValueMetadata([
        (b"\xff", b"a\0b"), (b"tag", b"value"), (b"tag", b""),
    ]))
    details = pa.struct([
        code, pa.field("text", pa.string(), nullable=False),
        pa.field("flag", pa.bool_()), pa.field("absent", pa.null()),
    ])
    item = pa.field("要素", details, metadata={b"member": b"\xfe"})
    empty_item = pa.field("empty element", pa.struct([]), nullable=False)
    schema = pa.schema([
        pa.field("items", pa.list_(item), metadata={b"parent": b"list"}),
        pa.field("empties", pa.list_(empty_item)),
    ], metadata={b"schema": b""})

    # The child at position 1 is a null Struct with valid leaf data.
    # Position 2 belongs to a null List range. Position 3 has a null code
    # with a physical byte and a null flag with a set physical value bit.
    codes = pa.Array.from_buffers(pa.int8(), 4, [pa.py_buffer(b"\x07"), pa.py_buffer(b"abcd")])
    strings = pa.array(["日本語", "hidden struct", "hidden list", ""])
    flags = pa.Array.from_buffers(pa.bool_(), 4, [pa.py_buffer(b"\x07"), pa.py_buffer(b"\x0d")])
    records = pa.Array.from_buffers(
        details, 4, [pa.py_buffer(b"\x0d")], children=[codes, strings, flags, pa.nulls(4)],
    )
    empty_records = pa.Array.from_buffers(empty_item.type, 4, [None], children=[])
    buffers = [pa.py_buffer(b"\x0d"), pa.py_buffer(struct.pack("<5i", 0, 2, 3, 3, 4))]
    columns = [
        pa.Array.from_buffers(field.type, 4, buffers, children=[child])
        for field, child in zip(schema, [records, empty_records], strict=True)
    ]
    batch = pa.RecordBatch.from_arrays(columns, schema=schema)
    batch.validate(full=True)
    if columns[0].to_pylist() != [
        [{"コード": 97, "text": "日本語", "flag": True, "absent": None}, None],
        None, [], [{"コード": None, "text": "", "flag": None, "absent": None}],
    ] or columns[1].to_pylist() != [[{}, {}], None, [], [{}]]:
        raise ValueError("unexpected PyArrow fixture semantics")
    return schema, [batch, batch.slice(2, 0), batch.slice(4, 0)]


def duckdb_fixture():
    payload = load_payload(fixture="nested")
    schema = pa.schema([
        pa.field("items", pa.list_(pa.field("l", pa.struct([
            pa.field("id", pa.int64()), pa.field("label", pa.string()),
        ])))),
    ])
    with pa.ipc.open_stream(payload) as reader:
        if not reader.schema.equals(schema, check_metadata=True) or (
            reader.schema[0].type.value_field.name != schema[0].type.value_field.name
        ):
            raise ValueError(f"DuckDB-Wasm List member or leaves differ: {reader.schema}")
        batch, = list(reader)
    if batch.to_pylist() != [
        {"items": [{"id": 9007199254740993, "label": "日本語"}, {"id": -1, "label": ""}]},
        {"items": []},
        {"items": None},
    ]:
        raise ValueError("DuckDB-Wasm List of Struct values differ from nested.sql")
    return payload, schema, [batch]


def verify_refusals(command):
    scalar = pa.field("leaf", pa.int8())
    nested = pa.list_(pa.struct([scalar]))
    for dtype in (
        pa.struct([pa.field("nested", nested)]),
        pa.list_(nested),
        pa.large_list(nested.value_type),
        pa.list_view(nested.value_type),
        pa.list_(nested.value_type, 1),
        pa.list_(pa.struct([pa.field("nested", nested)])),
    ):
        schema = pa.schema([pa.field("column", dtype)])
        for file_format in ("file", "stream"):
            result = invoke(command, "roundtrip", file_format, encode(file_format, schema, []))
            if (result.get("kind"), result.get("stage")) != ("unsupported", "roundtrip"):
                raise ValueError(f"{file_format}: expected Writer refusal for {dtype}: {result}")


def verify(target, schema, batches, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-list-struct-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        for source in ("file", "stream"):
            fixture = encode(source, schema, batches)
            metadata = wire_schema(fixture, source)
            for destination in ("file", "stream"):
                route = source if source == destination else f"{source}-to-{destination}"
                result = written_payload(invoke(command, "roundtrip", route, fixture))
                verify_output(result, destination, schema, batches, metadata)
            # Keep independent, nonzero List, Struct and leaf offsets at the Writer entry point.
            name = "file-list-struct" if source == "file" else "list-struct"
            result = written_payload(invoke(command, "write", name))
            verify_output(result, source, schema, batches, metadata)

        payload, expected_schema, expected_batches = duckdb
        for destination, route in (("stream", "stream"), ("file", "stream-to-file")):
            result = written_payload(invoke(command, "roundtrip", route, payload))
            verify_output(result, destination, expected_schema, expected_batches,
                          wire_schema(payload, "stream"))
        verify_refusals(command)
        health_check(command)
    print(f"{target}: List of Struct File/Stream matches PyArrow and raw DuckDB-Wasm", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    schema, batches = pyarrow_fixture()
    duckdb = duckdb_fixture()
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, schema, batches, duckdb)


if __name__ == "__main__":
    main()
