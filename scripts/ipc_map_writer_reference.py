#!/usr/bin/env python3
"""Check standard Map IPC with PyArrow and a raw DuckDB-Wasm capture."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from ipc_struct_writer_reference import encode, verify_output
from typed_array_reference import build_probe


def pyarrow_fixture():
    key = pa.field("鍵", pa.string(), nullable=False, metadata=pa.KeyValueMetadata([
        (b"tag", b"first"), (b"tag", b""),
    ]))
    value = pa.field("値", pa.int8(), metadata={b"\xff": b"a\0b"})
    kind = pa.map_(key, value, keys_sorted=True)
    schema = pa.schema([
        pa.field("items", kind, metadata={b"parent": b"map"}),
    ], metadata={b"schema": b""})
    values = pa.Array.from_buffers(pa.int8(), 4, [pa.py_buffer(b"\x0d"), pa.py_buffer(b"abcd")])
    entries = pa.StructArray.from_arrays(
        [pa.array(["", "日本語", "hidden" * 32, "z"]), values], fields=[key, value],
    )
    # The second (null) Map physically contains the third key and value.
    column = pa.Array.from_buffers(kind, 4, [
        pa.py_buffer(b"\x0d"), pa.py_buffer(struct.pack("<5i", 0, 2, 3, 3, 4)),
    ], children=[entries])
    batch = pa.RecordBatch.from_arrays([column], schema=schema)
    batch.validate(full=True)
    assert column.to_pylist() == [[("", 97), ("日本語", None)], None, [], [("z", 100)]]
    return schema, [batch, batch.slice(2, 0), batch.slice(4, 0)]


def record_pairs(metadata, record, slot):
    vector = metadata.ref(record, slot)
    return [struct.unpack_from("<qq", metadata.data, vector + 4 + 16 * i)
            for i in range(metadata.unpack("<I", vector))]


def duckdb_fixture():
    payload = load_payload(fixture="map")
    with pa.ipc.open_stream(payload) as reader:
        schema = reader.schema
        batch, = list(reader)
    assert schema == pa.schema([pa.field("quantities", pa.map_(pa.string(), pa.int64()))])
    batch.validate(full=True)
    assert batch.column(0).to_pylist() == [[("日本語", 9007199254740993), ("", -1)], [], None]

    # Audit the capture before it can serve as a raw fixture. Both entries,
    # keys and values are initialized, and the empty/null rows select no data.
    _, message = pa.ipc.MessageReader.open_stream(payload)
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    assert metadata.ref(record, 3) is None
    assert record_pairs(metadata, record, 1) == [(3, 1), (2, 0), (2, 0), (2, 0)]
    expected = [
        b"\xfb", struct.pack("<4i", 0, 2, 2, 2), b"", b"\xff",
        struct.pack("<3i", 0, 9, 9), "日本語".encode(), b"\xff",
        struct.pack("<2q", 9007199254740993, -1),
    ]
    body = bytes(message.body)
    cursor = 0
    for (offset, size), data in zip(record_pairs(metadata, record, 2), expected, strict=True):
        assert (offset, size) == (cursor, len(data))
        end = offset + size
        cursor = (end + 7) & ~7
        assert body[offset:end] == data and body[end:cursor] == bytes(cursor - end)
    assert cursor == len(body)
    return payload, schema, [batch]


def verify_map_schema(payload, file_format, *, sorted_keys, nullable_value=True):
    for buf, schema in schema_tables(payload, file_format):
        field, = buf.vector(schema, 1)
        assert buf.unpack("<B", buf.slot(field, 2)) == 17  # Type.Map
        entries, = buf.vector(field, 5)
        key, value = buf.vector(entries, 5)

        def flag(table, slot):
            pos = buf.slot(table, slot)
            return False if pos is None else bool(buf.unpack("<B", pos))

        assert flag(buf.ref(field, 3), 0) == sorted_keys
        assert flag(field, 1) and not flag(entries, 1) and not flag(key, 1)
        assert flag(value, 1) == nullable_value


def verify_refusals(command):
    simple = pa.map_(pa.string(), pa.int8())
    for dtype in (
        pa.map_(pa.large_string(), pa.int8()), pa.map_(pa.int32(), pa.int8()),
        pa.map_(pa.string(), pa.list_(pa.int8())), pa.map_(pa.string(), simple),
        pa.map_(pa.string(), pa.struct([pa.field("leaf", pa.int8())])),
        pa.list_(simple), pa.struct([pa.field("inner", simple)]),
    ):
        schema = pa.schema([pa.field("column", dtype)])
        for form in ("file", "stream"):
            result = invoke(command, "roundtrip", form, encode(form, schema, []))
            if (result.get("kind"), result.get("stage")) != ("unsupported", "roundtrip"):
                raise ValueError(f"{form}: expected Writer refusal for {dtype}: {result}")


def verify_wide_values(command):
    # Map offsets remain signed 32-bit; the scalar leaves have their own
    # signed 64-bit offsets. Only the independently typed values are wide.
    for kind, values in (
        (pa.large_string(), ["日本語", None, "hidden", ""]),
        (pa.large_binary(), [b"\xff", None, b"hidden", b""]),
    ):
        dtype = pa.map_(pa.string(), kind)
        schema = pa.schema([pa.field("map", dtype)])
        keys = pa.array(["a", "b", "hidden", ""], type=pa.string())
        column = pa.MapArray.from_arrays(
            [0, 2, 3, 3, 4], keys, pa.array(values, type=kind), type=dtype,
            mask=pa.array([False, True, False, False]),
        )
        batch = pa.record_batch([column], schema=schema)
        for source in ("file", "stream"):
            payload = encode(source, schema, [batch])
            for output in ("file", "stream"):
                route = source if source == output else f"{source}-to-{output}"
                data = written_payload(invoke(command, "roundtrip", route, payload))
                verify_output(data, output, schema, [batch], wire_schema(payload, source))
                verify_map_schema(data, output, sorted_keys=False)


def verify(target, schema, batches, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-map-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        for source in ("file", "stream"):
            fixture = encode(source, schema, batches)
            metadata = wire_schema(fixture, source)
            # PyArrow normalizes the Map child names in the in-memory schema.
            opener = pa.ipc.open_file if source == "file" else pa.ipc.open_stream
            with opener(fixture) as reader:
                projected = reader.schema
                read_batches = ([reader.get_batch(i) for i in range(reader.num_record_batches)]
                                if source == "file" else list(reader))
            for destination in ("file", "stream"):
                route = source if source == destination else f"{source}-to-{destination}"
                result = written_payload(invoke(command, "roundtrip", route, fixture))
                verify_output(result, destination, projected, read_batches, metadata)
                verify_map_schema(result, destination, sorted_keys=True)

            # The probe supplies four independently offset views to the Writer.
            # PyArrow's Map constructor cannot assign a custom entries field name.
            entries = metadata["fields"][0]["children"][0]
            entries.update(name="組", metadata=[["656e7472696573", "fe"]])
            name = "file-map" if source == "file" else "map"
            result = written_payload(invoke(command, "write", name))
            verify_output(result, source, projected, read_batches, metadata)
            verify_map_schema(result, source, sorted_keys=True)

            required_value = pa.field("value", pa.bool_(), nullable=False)
            required = pa.schema([pa.field("items", pa.map_(pa.string(), required_value))])
            fixture = encode(source, required, [])
            result = written_payload(invoke(command, "roundtrip", source, fixture))
            verify_map_schema(result, source, sorted_keys=False, nullable_value=False)

        payload, expected_schema, expected_batches = duckdb
        for destination, route in (("stream", "stream"), ("file", "stream-to-file")):
            result = written_payload(invoke(command, "roundtrip", route, payload))
            verify_output(result, destination, expected_schema, expected_batches,
                          wire_schema(payload, "stream"))
            verify_map_schema(result, destination, sorted_keys=False)
        verify_wide_values(command)
        verify_refusals(command)
        health_check(command)
    print(f"{target}: Map File/Stream matches PyArrow and raw DuckDB-Wasm", flush=True)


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
