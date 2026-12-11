#!/usr/bin/env python3
"""Check Float32/Float64 FixedSizeList IPC writing with PyArrow and a DuckDB-Wasm Float32 capture."""

import argparse
import math
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_map_writer_reference import record_pairs
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from ipc_struct_writer_reference import encode
from ipc_writer_reference import verify_framing
from typed_array_reference import build_probe


BITS = (0x80000000, 0x7FC12345, 0xBFC00000, 0x40200000, 0xDEADBEEF, 0x40400000)
DOUBLE_BITS = (0x8000000000000000, 0x7FF8000000012345, 0xBFF8000000000000,
               0x4004000000000000, 0x0123456789ABCDEF, 0x4008000000000000)
IDS = (9007199254740993, 9007199254740994, 9007199254740995, 9007199254740996)
VECTORS = ([1.0, 2.0, 3.0, 4.0], [1.0, 2.25, 3.0, 4.0],
           [4.0, 3.0, 2.0, 1.0], [0.0, -0.5, 0.0, 0.25])


def sliced_fixture(double=False):
    precision = pa.float64() if double else pa.float32()
    dtype, bits, one = (("Q", DOUBLE_BITS, 0x3FF0000000000000) if double
                        else ("I", BITS, 0x3F800000))
    child = pa.field("", precision, metadata=pa.KeyValueMetadata([
        (b"tag", b"first"), (b"tag", b""),
    ]))
    vector = pa.field("vector", pa.list_(child, 2), metadata={b"unit": b""})
    zero = pa.field("zero", pa.list_(pa.field("要素", precision, nullable=False), 0))
    schema = pa.schema([vector, zero], metadata={b"schema": b"vector"})
    values = pa.Array.from_buffers(precision, 10, [
        pa.py_buffer(b"\xbf\x03"),
        pa.py_buffer(struct.pack(f"<10{dtype}", one, one, *bits, 0, 0)),
    ])
    mask = pa.py_buffer(b"\x0b")
    batch = pa.record_batch([
        pa.Array.from_buffers(vector.type, 4, [mask], children=[values]),
        pa.Array.from_buffers(zero.type, 4, [mask], children=[values.slice(0, 0)]),
    ], schema=schema)
    batch.validate(full=True)
    return schema, [batch.slice(1, 3), batch.slice(4, 0)]


def verify_layout(message, nodes, buffers):
    assert message.type == "record batch" and message.metadata_version == pa.ipc.MetadataVersion.V5
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    assert metadata.ref(record, 3) is None  # Uncompressed.
    assert record_pairs(metadata, record, 1) == nodes
    body = bytes(message.body)
    cursor = 0
    for (offset, size), data in zip(record_pairs(metadata, record, 2), buffers, strict=True):
        assert (offset, size) == (cursor, len(data))
        end = offset + size
        cursor = (end + 7) & ~7
        assert body[offset:end] == data and body[end:cursor] == bytes(cursor - end)
    assert cursor == len(body)


def verify_types(payload, fmt, schema, expected_wire_schema):
    verify_framing(payload, fmt)
    assert wire_schema(payload, fmt) == expected_wire_schema
    for buf, table in schema_tables(payload, fmt):
        for field, expected in zip(buf.vector(table, 1), schema, strict=True):
            if not pa.types.is_fixed_size_list(expected.type):
                continue
            assert buf.unpack("<B", buf.slot(field, 2)) == 16  # FixedSizeList.
            kind = buf.ref(field, 3)
            slot = buf.slot(kind, 0, width=4)
            assert (0 if slot is None else buf.unpack("<i", slot)) == expected.type.list_size
            child, = buf.vector(field, 5)
            assert buf.string(child, 0) == expected.type.value_field.name.encode()
            assert buf.unpack("<B", buf.slot(child, 2)) == 3  # FloatingPoint.
            precision = buf.ref(child, 3)
            expected_precision = 2 if pa.types.is_float64(expected.type.value_type) else 1
            assert buf.unpack("<h", buf.slot(precision, 0, width=2)) == expected_precision


def verify_output(payload, fmt, schema, expected_wire_schema, fixture, with_batches):
    verify_types(payload, fmt, schema, expected_wire_schema)
    frames = payload[8:] if fmt == "file" else payload
    opener = pa.ipc.open_file if fmt == "file" else pa.ipc.open_stream
    with pa.ipc.open_stream(frames) as header, opener(payload) as reader:
        for observed in (reader.schema, header.schema):
            assert observed.equals(schema, check_metadata=True)
            for got, expected in zip(observed, schema, strict=True):
                if pa.types.is_fixed_size_list(expected.type):
                    assert got.type.value_field.equals(expected.type.value_field, check_metadata=True)
        batches = ([reader.get_batch(i) for i in range(reader.num_record_batches)]
                   if fmt == "file" else list(reader))
        for batch in batches:
            batch.validate(full=True)
        if not with_batches:
            assert not batches
            layout = []
        elif fixture == "vector":
            batch, = batches
            assert batch.column(0).to_pylist() == list(IDS)
            assert batch.column(1).to_pylist() == list(VECTORS)
            layout = [([(4, 0), (4, 0), (16, 0)],
                       [b"", struct.pack("<4q", *IDS), b"", b"",
                        struct.pack("<16f", *(value for vector in VECTORS for value in vector))])]
        else:
            batch, empty = batches
            assert empty.num_rows == 0
            first, hidden, last = batch.column(0).to_pylist()
            assert first[0] == 0 and math.copysign(1, first[0]) == -1 and math.isnan(first[1])
            assert hidden is None and last == [None, 3.0]
            assert batch.column(1).to_pylist() == [[], None, []]
            float_bytes = (struct.pack("<6Q", *DOUBLE_BITS) if fixture == "sliced-double"
                           else struct.pack("<6I", *BITS))
            layout = [
                ([(3, 1), (6, 1), (3, 1), (0, 0)], [
                    b"\x05", b"\x2f", float_bytes, b"\x05", b"", b"",
                ]),
                ([(0, 0)] * 4, [b""] * 6),
            ]

    messages = pa.ipc.MessageReader.open_stream(frames)
    schema_message = next(messages)
    assert schema_message.type == "schema" and schema_message.metadata_version == pa.ipc.MetadataVersion.V5
    for message, (nodes, buffers) in zip(messages, layout, strict=True):
        verify_layout(message, nodes, buffers)


def verify_routes(command, payload, source, schema, fixture, with_batches=True):
    expected = wire_schema(payload, source)
    for destination in ("file", "stream"):
        route = source if source == destination else f"{source}-to-{destination}"
        result = written_payload(invoke(command, "roundtrip", route, payload))
        verify_output(result, destination, schema, expected, fixture, with_batches)


def verify(target, raw):
    schema, batches = sliced_fixture()
    double_schema, double_batches = sliced_fixture(double=True)
    vector_schema = pa.schema([
        pa.field("item_id", pa.int64()),
        pa.field("embedding", pa.list_(pa.field("", pa.float32()), 4)),
    ])
    with pa.ipc.open_stream(raw) as reader:
        assert reader.schema.equals(vector_schema, check_metadata=True)
        vector, = list(reader)
        vector.validate(full=True)

    with TemporaryDirectory(prefix="arrow-ipc-fixed-size-list-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        for source in ("file", "stream"):
            for selected in (batches, []):
                verify_routes(command, encode(source, schema, selected), source, schema,
                              "sliced", with_batches=bool(selected))
            for selected in (double_batches, []):
                verify_routes(command, encode(source, double_schema, selected), source, double_schema,
                              "sliced-double", with_batches=bool(selected))
            name = "file-fixed-size-list" if source == "file" else "fixed-size-list"
            result = written_payload(invoke(command, "write", name))
            verify_output(result, source, schema, wire_schema(encode(source, schema, []), source),
                          "sliced", True)
            result = written_payload(invoke(command, "write", name + "-double"))
            verify_output(result, source, double_schema,
                          wire_schema(encode(source, double_schema, []), source),
                          "sliced-double", True)

        verify_routes(command, raw, "stream", vector_schema, "vector")
        verify_routes(command, encode("file", vector_schema, [vector]), "file", vector_schema, "vector")
        health_check(command)
    print(f"{target}: Float32/Float64 FixedSizeList matches PyArrow; Float32 DuckDB-Wasm capture unchanged", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    raw = load_payload(fixture="vector")
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, raw)


if __name__ == "__main__":
    main()
