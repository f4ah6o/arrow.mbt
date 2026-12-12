#!/usr/bin/env python3
"""Check integer and floating-point FixedSizeList IPC and Feather V2 with PyArrow."""

import argparse
import io
import math
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import feather

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_lz4_file_reference import compare_buffers, compare_file, output
from ipc_map_writer_reference import record_pairs
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from ipc_struct_writer_reference import encode
from ipc_writer_reference import verify_framing
from typed_array_reference import build_probe


HALF_BITS = (0x8000, 0x7E45, 0xBE00, 0x4100, 0xDEAD, 0x4200)
BITS = (0x80000000, 0x7FC12345, 0xBFC00000, 0x40200000, 0xDEADBEEF, 0x40400000)
DOUBLE_BITS = (0x8000000000000000, 0x7FF8000000012345, 0xBFF8000000000000,
               0x4004000000000000, 0x0123456789ABCDEF, 0x4008000000000000)
SIGNED_VALUES = (-128, 127, -2, 4, -83, 3)
UNSIGNED_VALUES = (0, 255, 128, 4, 173, 128)
INT16_VALUES = (-32768, 32767, -258, 0x1234, -8531, 0x3456)
UINT16_VALUES = (0, 65535, 0x9234, 0x1234, 0xDEAD, 32768)
INT32_VALUES = (-2**31, 2**31 - 1, -0x1234567, 0x13579BDF, -0x21524111, 0x12345678)
UINT32_VALUES = (0, 2**32 - 1, 0x92345678, 0x13579BDF, 0xDEADBEEF, 0x89ABCDEF)
INT64_VALUES = (-2**63, 2**63 - 1, -0x0123456789ABCDEF, 0x13579BDF2468ACE0,
                -0x2152411021524111, 0x0123456789ABCDEF)
UINT64_VALUES = (0, 2**64 - 1, 0x923456789ABCDEF0, 0x13579BDF2468ACE0,
                 0xDEADBEEF01234567, 0xFEDCBA9876543210)
LZ4_REWRITE_TYPES = (pa.uint16(), pa.int32(), pa.uint32(), pa.int64(), pa.uint64())
SLICED_VALUES = {
    pa.int8(): ("b", SIGNED_VALUES, 1),
    pa.uint8(): ("B", UNSIGNED_VALUES, 1),
    pa.int16(): ("h", INT16_VALUES, 1),
    pa.uint16(): ("H", UINT16_VALUES, 1),
    pa.int32(): ("i", INT32_VALUES, 1),
    pa.uint32(): ("I", UINT32_VALUES, 1),
    pa.int64(): ("q", INT64_VALUES, 1),
    pa.uint64(): ("Q", UINT64_VALUES, 1),
    pa.float16(): ("H", HALF_BITS, 0x3C00),
    pa.float32(): ("I", BITS, 0x3F800000),
    pa.float64(): ("Q", DOUBLE_BITS, 0x3FF0000000000000),
}
WIRE_PRECISION = {pa.float16(): 0, pa.float32(): 1, pa.float64(): 2}
IDS = (9007199254740993, 9007199254740994, 9007199254740995, 9007199254740996)
VECTORS = ([1.0, 2.0, 3.0, 4.0], [1.0, 2.25, 3.0, 4.0],
           [4.0, 3.0, 2.0, 1.0], [0.0, -0.5, 0.0, 0.25])


def sliced_fixture(precision):
    dtype, bits, one = SLICED_VALUES[precision]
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


def verify_layout(message, nodes, buffers, compressed):
    assert message.type == "record batch" and message.metadata_version == pa.ipc.MetadataVersion.V5
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    assert (metadata.ref(record, 3) is not None) == compressed
    assert record_pairs(metadata, record, 1) == nodes
    if compressed:
        # compare_buffers checks the descriptors, padding and decoded bytes.
        return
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
            tag = buf.unpack("<B", buf.slot(child, 2))
            precision = buf.ref(child, 3)
            element = expected.type.value_type
            if pa.types.is_integer(element):
                assert tag == 2  # Int.
                assert buf.unpack("<i", buf.slot(precision, 0, width=4)) == element.bit_width
                slot = buf.slot(precision, 1)
                is_signed = 0 if slot is None else buf.unpack("<B", slot)
                assert is_signed == pa.types.is_signed_integer(element)
            else:
                assert tag == 3  # FloatingPoint.
                slot = buf.slot(precision, 0, width=2)
                observed_precision = 0 if slot is None else buf.unpack("<h", slot)  # Defaults to HALF.
                assert observed_precision == WIRE_PRECISION[expected.type.value_type]


def verify_sliced_values(batch):
    first, hidden, last = batch.column(0).to_pylist()
    element = batch.schema.field(0).type.value_type
    if pa.types.is_integer(element):
        _, values, _ = SLICED_VALUES[element]
        assert first == list(values[:2]) and last == [None, values[-1]]
        assert all(type(value) is int for value in (*first, last[-1]))
    else:
        assert first[0] == 0 and math.copysign(1, first[0]) == -1 and math.isnan(first[1])
        assert last == [None, 3.0]
    assert hidden is None
    assert batch.column(1).to_pylist() == [[], None, []]


def verify_output(payload, fmt, schema, expected_wire_schema, fixture, with_batches, *, compressed=False):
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
            verify_sliced_values(batch)
            dtype, bits, _ = SLICED_VALUES[schema.field(0).type.value_type]
            value_bytes = struct.pack(f"<6{dtype}", *bits)
            layout = [
                ([(3, 1), (6, 1), (3, 1), (0, 0)], [
                    b"\x05", b"\x2f", value_bytes, b"\x05", b"", b"",
                ]),
                ([(0, 0)] * 4, [b""] * 6),
            ]

    messages = pa.ipc.MessageReader.open_stream(frames)
    schema_message = next(messages)
    assert schema_message.type == "schema" and schema_message.metadata_version == pa.ipc.MetadataVersion.V5
    for message, (nodes, buffers) in zip(messages, layout, strict=True):
        verify_layout(message, nodes, buffers, compressed)


def verify_lz4_output(encoded, raw, schema, expected, with_batches):
    kinds, _ = compare_buffers(encoded, raw)
    verify_output(encoded, "file", schema, expected, "sliced", with_batches, compressed=True)
    table = feather.read_table(io.BytesIO(encoded))
    table.validate(full=True)
    assert table.schema.equals(schema, check_metadata=True)
    if with_batches:
        assert {"raw", "empty"} <= kinds
        if pa.types.is_integer(schema.field(0).type.value_type):
            assert kinds == {"raw", "empty"}
        verify_sliced_values(table)
    else:
        assert not kinds and table.num_rows == 0


def verify_repeated_lz4(command, vector):
    precision = vector.type.value_type
    dtype, bits, _ = SLICED_VALUES[precision]
    rows = 1024
    # Repeat a null with nonzero hidden bits and a valid negative zero.
    values = pa.Array.from_buffers(precision, 2 * rows, [
        pa.py_buffer(b"\xaa" * (rows // 4)),
        pa.py_buffer(struct.pack(f"<2{dtype}", bits[4], bits[0]) * rows),
    ])
    column = pa.Array.from_buffers(vector.type, rows, [None], children=[values])
    schema = pa.schema([vector])
    batch = pa.record_batch([column], schema=schema)
    _, _, kinds, modes = compare_file(
        command, encode("file", schema, [batch]), pa.Table.from_batches([batch]), [rows],
    )
    assert kinds == {"empty", "framed"} and modes == {"compressed"}


def verify_integer_lz4_frame(command, vector):
    element = vector.type.value_type
    dtype, values, _ = SLICED_VALUES[element]
    rows = 1024
    parent_validity = b"\x55" * (rows // 8)
    child_validity = b"\xbb" * (rows // 4)
    # Each pair of rows has two valid values, then a null parent covering
    # both a null child with hidden bytes and a physically valid child.
    raw_values = struct.pack(f"<4{dtype}", values[0], values[1], values[4], values[2]) * (rows // 2)
    child = pa.Array.from_buffers(element, 2 * rows, [
        pa.py_buffer(child_validity), pa.py_buffer(raw_values),
    ])
    schema = pa.schema([vector])
    column = pa.Array.from_buffers(vector.type, rows, [pa.py_buffer(parent_validity)], children=[child])
    batch = pa.record_batch([column], schema=schema)
    payload = encode("file", schema, [batch])
    raw = output(command, "file", payload)
    expected_schema = wire_schema(payload, "file")
    nodes = [(rows, rows // 2), (2 * rows, rows // 2)]
    buffers = [parent_validity, child_validity, raw_values]
    verify_types(raw, "file", schema, expected_schema)
    _, message = pa.ipc.MessageReader.open_stream(raw[8:])
    verify_layout(message, nodes, buffers, False)
    encoded_files = [output(command, "file-lz4", payload)]
    if element in LZ4_REWRITE_TYPES:
        encoded_files.append(output(command, "stream-to-file-lz4", encode("stream", schema, [batch])))
    for encoded in encoded_files:
        verify_types(encoded, "file", schema, expected_schema)
        _, message = pa.ipc.MessageReader.open_stream(encoded[8:])
        verify_layout(message, nodes, buffers, True)
        assert compare_buffers(encoded, raw) == ({"framed"}, {"compressed"})
        table = feather.read_table(io.BytesIO(encoded))
        table.validate(full=True)
        assert table.equals(pa.Table.from_batches([batch]), check_metadata=True)


def verify_routes(command, payload, source, schema, fixture, with_batches=True):
    expected = wire_schema(payload, source)
    for destination in ("file", "stream"):
        route = source if source == destination else f"{source}-to-{destination}"
        result = written_payload(invoke(command, "roundtrip", route, payload))
        verify_output(result, destination, schema, expected, fixture, with_batches)


def verify(target, raw):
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
        float_suffixes = {pa.float16(): "-half", pa.float32(): "", pa.float64(): "-double"}
        for precision in SLICED_VALUES:
            suffix = float_suffixes.get(precision, f"-{precision}")
            schema, batches = sliced_fixture(precision)
            for source in ("file", "stream"):
                for selected in (batches, []):
                    verify_routes(command, encode(source, schema, selected), source, schema,
                                  "sliced", with_batches=bool(selected))
                name = "file-fixed-size-list" if source == "file" else "fixed-size-list"
                result = written_payload(invoke(command, "write", name + suffix))
                schema_only = encode(source, schema, [])
                expected = wire_schema(schema_only, source)
                verify_output(result, source, schema, expected, "sliced", True)
                if source == "file":
                    name = "file-lz4-fixed-size-list" + suffix
                    encoded = written_payload(invoke(command, "write", name))
                    verify_lz4_output(encoded, result, schema, expected, True)
                    if precision in LZ4_REWRITE_TYPES:
                        verify_routes(command, encoded, "file", schema, "sliced")
                        for selected in (batches, []):
                            file_input = encode("file", schema, selected)
                            stream_input = encode("stream", schema, selected)
                            uncompressed = output(command, "stream-to-file", stream_input)
                            for route, payload in (("file-lz4", file_input),
                                                   ("stream-to-file-lz4", stream_input)):
                                verify_lz4_output(output(command, route, payload),
                                                  uncompressed, schema, expected, bool(selected))
                    else:
                        verify_lz4_output(output(command, "file-lz4", schema_only),
                                          output(command, "file", schema_only), schema, expected, False)
            if pa.types.is_integer(precision):
                verify_integer_lz4_frame(command, schema.field(0))
            else:
                verify_repeated_lz4(command, schema.field(0))

        verify_routes(command, raw, "stream", vector_schema, "vector")
        verify_routes(command, encode("file", vector_schema, [vector]), "file", vector_schema, "vector")
        health_check(command)
    print(f"{target}: integer and floating-point FixedSizeList IPC and LZ4 Feather V2 match PyArrow; "
          "Float32 DuckDB-Wasm capture unchanged", flush=True)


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
