#!/usr/bin/env python3
"""Gate standard scalar Struct output with PyArrow and a captured DuckDB-Wasm IPC fixture."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import types as at

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_schema import SchemaBuffer, wire_schema
from ipc_writer_reference import verify_framing
from typed_array_reference import build_probe


def pyarrow_fixture():
    member = pa.field("コード", pa.int8(), metadata=pa.KeyValueMetadata([
        (b"\xff", b"a\0b"), (b"tag", b"value"), (b"tag", b""),
    ]))
    text = pa.field("text", pa.string(), nullable=False)
    details = pa.field("details", pa.struct([member, text]), metadata={b"parent": b"metadata"})
    empty = pa.field("empty", pa.struct([]))
    # Slots 1 and 2 contain physical bytes hidden by the parent and child
    # bitmaps respectively. Test data built from Python values would lose slot 2.
    codes = pa.Array.from_buffers(pa.int8(), 3, [pa.py_buffer(b"\x03"), pa.py_buffer(b"abc")])
    strings = pa.array(["日本語", "hidden", ""])
    validity = [pa.py_buffer(b"\x05")]
    columns = [
        pa.Array.from_buffers(details.type, 3, validity, children=[codes, strings]),
        pa.Array.from_buffers(empty.type, 3, validity, children=[]),
    ]
    schema = pa.schema([details, empty])
    batch = pa.RecordBatch.from_arrays(columns, schema=schema)
    batch.validate(full=True)
    return schema, [batch, batch.slice(3, 0)]


def encode(file_format, schema, batches):
    sink = pa.BufferOutputStream()
    writer = pa.ipc.new_file if file_format == "file" else pa.ipc.new_stream
    with writer(sink, schema) as stream:
        for batch in batches:
            stream.write_batch(batch)
    return sink.getvalue().to_pybytes()


def expected_layout(batch):
    nodes = []
    buffers = []

    def column_layout(column):
        length = len(column)
        nodes.append((length, column.null_count))
        kind = column.type
        if at.is_null(kind):
            return
        validity = bytearray((length + 7) // 8) if column.null_count else bytearray()
        if validity:
            for index, valid in enumerate(column.is_valid().to_pylist()):
                if valid:
                    validity[index // 8] |= 1 << (index % 8)
        buffers.append(bytes(validity))
        if at.is_list(kind) or at.is_large_list(kind) or at.is_map(kind):
            offsets = column.offsets.to_pylist()
            token = "q" if at.is_large_list(kind) else "i"
            buffers.append(struct.pack(f"<{length + 1}{token}", *(i - offsets[0] for i in offsets)))
            column_layout(column.values.slice(offsets[0], offsets[-1] - offsets[0]))
        elif at.is_struct(kind):
            for index in range(kind.num_fields):
                column_layout(column.field(index))
        elif at.is_string(kind) or at.is_binary(kind) or at.is_large_string(kind) or at.is_large_binary(kind):
            _, offsets, values = column.buffers()
            width, token = (8, "q") if at.is_large_string(kind) or at.is_large_binary(kind) else (4, "i")
            form = f"<{length + 1}{token}"
            indices = struct.unpack_from(form, offsets, width * column.offset)
            buffers.append(struct.pack(form, *(i - indices[0] for i in indices)))
            buffers.append(bytes(values[indices[0]:indices[-1]]))
        elif at.is_boolean(kind):
            values = bytearray((length + 7) // 8)
            data = column.buffers()[1]
            for index in range(length):
                bit = column.offset + index
                if data[bit // 8] & (1 << (bit % 8)):
                    values[index // 8] |= 1 << (index % 8)
            buffers.append(bytes(values))
        elif at.is_integer(kind) or at.is_floating(kind):
            width = kind.bit_width // 8
            start = column.offset * width
            buffers.append(bytes(column.buffers()[1][start:start + length * width]))
        else:
            raise ValueError(f"unexpected nested fixture type: {kind}")

    for column in batch.columns:
        column_layout(column)
    return nodes, buffers


def verify_layout(message, batch):
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    if metadata.ref(record, 3) is not None:
        raise ValueError("unexpected body compression")
    expected_nodes, expected_buffers = expected_layout(batch)

    def read_pairs(slot):
        vector = metadata.ref(record, slot)
        count = metadata.unpack("<I", vector)
        return [(metadata.unpack("<q", vector + 4 + 16 * i),
                 metadata.unpack("<q", vector + 12 + 16 * i)) for i in range(count)]

    if read_pairs(1) != expected_nodes:
        raise ValueError("wrong field node preorder, lengths or null counts")
    body = bytes(message.body)
    cursor = 0
    for (offset, size), expected in zip(read_pairs(2), expected_buffers, strict=True):
        if offset != cursor or size != len(expected) or body[offset:offset + size] != expected:
            raise ValueError("wrong selected validity, offsets or physical values")
        cursor = (offset + size + 7) & ~7
    if cursor != len(body):
        raise ValueError("wrong IPC body length")


def verify_output(payload, file_format, schema, batches, expected_wire_schema):
    verify_framing(payload, file_format)
    if wire_schema(payload, file_format) != expected_wire_schema:
        raise ValueError(f"{file_format}: ordered field names or raw metadata changed")
    if file_format == "file":
        with pa.ipc.open_stream(payload[8:]) as header:
            if not header.schema.equals(schema, check_metadata=True):
                raise ValueError(f"file: header types or nullability changed: {header.schema}")
    opener = pa.ipc.open_file if file_format == "file" else pa.ipc.open_stream
    with opener(payload) as reader:
        if not reader.schema.equals(schema, check_metadata=True):
            raise ValueError(f"{file_format}: schema changed: {reader.schema}")
        actual = ([reader.get_batch(i) for i in range(reader.num_record_batches)]
                  if file_format == "file" else list(reader))
        for got, want in zip(actual, batches, strict=True):
            got.validate(full=True)
            if got.num_rows != want.num_rows or not got.equals(want, check_metadata=True):
                raise ValueError(f"{file_format}: logical batch or row count changed")
            for column, expected in zip(got.columns, want.columns, strict=True):
                if at.is_struct(column.type):
                    for index, field in enumerate(expected.type):
                        if not column.type[index].equals(field, check_metadata=True):
                            raise ValueError(f"{file_format}: child field changed")
                        if not column.field(index).equals(expected.field(index)):
                            raise ValueError(f"{file_format}: physical child selection changed")

    frames = payload[8:] if file_format == "file" else payload
    messages = pa.ipc.MessageReader.open_stream(frames)
    if next(messages).type != "schema":
        raise ValueError(f"{file_format}: expected schema first")
    for message, batch in zip(messages, batches, strict=True):
        if message.type != "record batch":
            raise ValueError(f"{file_format}: unexpected message type")
        verify_layout(message, batch)


def duckdb_fixture():
    payload = load_payload(fixture="struct")
    expected_schema = pa.schema([
        pa.field("label", pa.string()),
        pa.field("details", pa.struct([pa.field("number", pa.int64()), pa.field("name", pa.string())])),
    ])
    with pa.ipc.open_stream(payload) as reader:
        if not reader.schema.equals(expected_schema, check_metadata=True):
            raise ValueError("DuckDB-Wasm Struct schema differs from struct.sql")
        batch, = list(reader)
    if batch.to_pylist() != [
        {"label": "value", "details": {"number": 9007199254740993, "name": "日本語"}},
        {"label": "null_member", "details": {"number": None, "name": ""}},
        {"label": "null_struct", "details": None},
    ]:
        raise ValueError("DuckDB-Wasm Struct values differ from struct.sql")
    # Compare the pinned canonicalized capture's physical buffers, including null slots
    # whose contents are unspecified by SQL.
    return payload, expected_schema, [batch]


def verify(target, schema, batches, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-struct-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        for source in ("file", "stream"):
            fixture = encode(source, schema, batches)
            metadata = wire_schema(fixture, source)
            for destination in ("file", "stream"):
                route = source if source == destination else f"{source}-to-{destination}"
                result = written_payload(invoke(command, "roundtrip", route, fixture))
                verify_output(result, destination, schema, batches, metadata)
            # Direct construction keeps the separate parent/child offsets up
            # to the Writer boundary instead of normalizing them through IPC first.
            name = "file-struct" if source == "file" else "struct"
            result = written_payload(invoke(command, "write", name, b""))
            verify_output(result, source, schema, batches, metadata)

        payload, expected_schema, expected_batches = duckdb
        for destination, route in (("stream", "stream"), ("file", "stream-to-file")):
            result = written_payload(invoke(command, "roundtrip", route, payload))
            verify_output(result, destination, expected_schema, expected_batches,
                          wire_schema(payload, "stream"))
        health_check(command)
    print(f"{target}: Struct File/Stream matches PyArrow and the canonicalized DuckDB-Wasm Stream", flush=True)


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
