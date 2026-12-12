#!/usr/bin/env python3
"""Check Struct with scalar List and LargeList members against PyArrow and DuckDB-Wasm."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_map_writer_reference import record_pairs
from ipc_schema import SchemaBuffer, wire_schema
from ipc_struct_writer_reference import encode, verify_output
from typed_array_reference import build_probe


def pyarrow_fixture(*, large=False, mixed=False, lz4=False):
    number = pa.field("要素", pa.int8(), metadata=pa.KeyValueMetadata([
        (b"tag", b"first"), (b"tag", b""),
    ]))
    text = pa.field("text", pa.large_string(), nullable=False, metadata={b"\xff": b"a\0b"})
    numbers = pa.field("numbers", (pa.large_list if large else pa.list_)(number),
                       metadata={b"member": b"list"})
    code = pa.field("code", pa.int8(), nullable=False)
    labels = pa.field("labels", (pa.large_list if large and not mixed else pa.list_)(text))
    summary = pa.field("summary", pa.struct([numbers, code, labels]),
                       metadata={b"parent": b"struct"})
    schema = pa.schema([summary], metadata={b"schema": b""})

    def int8(values, mask=None):
        return pa.Array.from_buffers(pa.int8(), len(values), [mask, pa.py_buffer(values)])

    def list_array(field, offsets, mask, values):
        offset_type = "q" if pa.types.is_large_list(field.type) else "i"
        return pa.Array.from_buffers(field.type, len(offsets) - 1, [
            pa.py_buffer(bytes([mask])),
            pa.py_buffer(struct.pack(f"<{len(offsets)}{offset_type}", *offsets)),
        ], children=[values])

    # Struct row 1 hides valid List data. The numbers List hides a physical
    # int8 in row 2 and the labels List hides a physical string in row 3.
    column = pa.Array.from_buffers(summary.type, 4, [pa.py_buffer(b"\x0d")], children=[
        list_array(numbers, [0, 2, 3, 4, 4], 0x0b, int8(b"abcd", pa.py_buffer(b"\x0e"))),
        int8(bytes([10, 20, 30, 40])),
        list_array(labels, [0, 1, 2, 2, 3], 0x07,
                   pa.array(["日本語", "hidden" * (128 if lz4 else 1), "tail"],
                            type=pa.large_string())),
    ])
    batch = pa.record_batch([column], schema=schema)
    batch.validate(full=True)
    assert column.to_pylist() == [
        {"numbers": [None, 98], "code": 10, "labels": ["日本語"]},
        None,
        {"numbers": None, "code": 30, "labels": []},
        {"numbers": [], "code": 40, "labels": None},
    ]
    batches = [batch, batch.slice(2, 0), batch.slice(4, 0)]
    if lz4:
        batches.append(batch.slice(2, 2))
    return schema, batches


def duckdb_fixture():
    payload = load_payload(fixture="struct-list")
    expected_schema = pa.schema([pa.field("summary", pa.struct([
        pa.field("id", pa.int64()),
        pa.field("labels", pa.list_(pa.field("l", pa.string()))),
    ]))])
    with pa.ipc.open_stream(payload) as reader:
        assert reader.schema.equals(expected_schema, check_metadata=True)
        batch, = list(reader)
    batch.validate(full=True)
    assert batch.to_pylist() == [
        {"summary": {"id": 9007199254740993, "labels": ["日本語", ""]}},
        {"summary": {"id": -1, "labels": []}},
        {"summary": {"id": 1, "labels": None}},
    ]

    # Verify every physical buffer and its padding in the original capture.
    schema_message, message = pa.ipc.MessageReader.open_stream(payload)
    assert (schema_message.type, message.type) == ("schema", "record batch")
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    assert metadata.ref(record, 3) is None
    assert record_pairs(metadata, record, 1) == [(3, 0), (3, 0), (3, 1), (2, 0)]
    expected = [
        b"\xff", b"\xff", struct.pack("<3q", 9007199254740993, -1, 1),
        b"\xfb", struct.pack("<4i", 0, 2, 2, 2), b"\xff",
        struct.pack("<3i", 0, 9, 9), "日本語".encode(),
    ]
    body = bytes(message.body)
    cursor = 0
    for (offset, size), data in zip(record_pairs(metadata, record, 2), expected, strict=True):
        assert (offset, size) == (cursor, len(data))
        end = offset + size
        cursor = (end + 7) & ~7
        assert body[offset:end] == data and body[end:cursor] == bytes(cursor - end)
    assert cursor == len(body) == 104
    return payload, expected_schema, [batch]


def verify_writer_guard(command, route, payload):
    result = invoke(command, "roundtrip", route, payload)
    if (result.get("kind"), result.get("stage")) != ("unsupported", "roundtrip"):
        raise ValueError(f"{route}: expected Writer refusal, got {result}")


def verify(target, fixtures, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-struct-list-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        for name, schema, batches in fixtures:
            for source in ("file", "stream"):
                metadata = wire_schema(encode(source, schema, []), source)
                for expected in (batches, []):
                    fixture = encode(source, schema, expected)
                    for destination in ("file", "stream"):
                        route = source if source == destination else f"{source}-to-{destination}"
                        result = written_payload(invoke(command, "roundtrip", route, fixture))
                        verify_output(result, destination, schema, expected, metadata)
                    if name == "struct-large-list" and source == "stream":
                        verify_writer_guard(command, "stream-deltas", fixture)

                # Keep three levels of nonzero offsets up to the Writer boundary.
                direct = "file-" + name if source == "file" else name
                result = written_payload(invoke(command, "write", direct))
                verify_output(result, source, schema, batches, metadata)
                if name == "struct-large-list":
                    result = written_payload(invoke(command, "write", direct + "-schema"))
                    verify_output(result, source, schema, [], metadata)

        payload, expected_schema, expected_batches = duckdb
        for destination, route in (("stream", "stream"), ("file", "stream-to-file")):
            result = written_payload(invoke(command, "roundtrip", route, payload))
            verify_output(result, destination, expected_schema, expected_batches,
                          wire_schema(payload, "stream"))
        health_check(command)
    print(f"{target}: Struct with scalar List and LargeList matches PyArrow, List matches DuckDB-Wasm",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    fixtures = [
        ("struct-list", *pyarrow_fixture()),
        ("struct-large-list", *pyarrow_fixture(large=True)),
    ]
    duckdb = duckdb_fixture()
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, fixtures, duckdb)


if __name__ == "__main__":
    main()
