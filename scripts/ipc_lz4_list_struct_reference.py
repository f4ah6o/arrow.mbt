#!/usr/bin/env python3
"""Gate LZ4 File and Feather V2 for scalar, List, LargeList, Struct and Map columns."""

import argparse
import hashlib
import io
import json
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import feather, json as arrow_json

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_list_struct_writer_reference import duckdb_fixture, pyarrow_fixture
from ipc_list_writer_reference import direct_large_list_fixture
from ipc_lz4_file_reference import compare_buffers, output, record_bodies, require
from ipc_map_writer_reference import duckdb_fixture as duckdb_map_fixture
from ipc_map_writer_reference import pyarrow_fixture as map_fixture, verify_map_schema
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from ipc_struct_list_writer_reference import duckdb_fixture as duckdb_struct_list_fixture
from ipc_struct_list_writer_reference import pyarrow_fixture as struct_list_fixture
from ipc_struct_writer_reference import duckdb_fixture as duckdb_struct_fixture
from ipc_struct_writer_reference import expected_layout, pyarrow_fixture as sliced_struct, verify_output
from typed_array_reference import build_probe


def make_file(schema, batches):
    sink = pa.BufferOutputStream()
    metadata = pa.KeyValueMetadata([(b"footer", b"\xff\0"), (b"footer", b"")])
    with pa.ipc.new_file(sink, schema, options=pa.ipc.IpcWriteOptions(compression="lz4"),
                         metadata=metadata) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def footer_metadata(payload):
    (footer, _), _ = schema_tables(payload, "file")
    return footer.metadata(footer.root(), 4)


def require_frames(payload):
    require(any(buf[8:12] == b"\x04\x22\x4d\x18"
                for record in record_bodies(payload, True) for buf in record),
            "PyArrow input needs at least one standard LZ4 frame")


def check_nodes(payload, batches):
    messages = pa.ipc.MessageReader.open_stream(payload[8:])
    require(next(messages).type == "schema", "missing File schema message")
    for message, batch in zip(messages, batches, strict=True):
        require(message.type == "record batch", "expected a record batch")
        buf = SchemaBuffer(message.metadata)
        record = buf.ref(buf.root(), 2)
        vector = buf.ref(record, 1)
        nodes = [(buf.unpack("<q", pos), buf.unpack("<q", pos + 8))
                 for pos in range(vector + 4, vector + 4 + 16 * buf.unpack("<I", vector), 16)]
        require(nodes == expected_layout(batch)[0], "compressed FieldNode order or counts differ")


def verify_file(command, compressed, raw, schema, batches, expected_wire, footer):
    verify_output(raw, "file", schema, batches, expected_wire)
    require(wire_schema(compressed, "file") == expected_wire, "compressed wire schema differs")
    require(footer_metadata(compressed) == footer_metadata(raw) == footer,
            "ordered raw File footer metadata differs")
    check_nodes(compressed, batches)
    kinds, _ = compare_buffers(compressed, raw)
    with pa.ipc.open_file(compressed) as reader:
        require(reader.schema.equals(schema, check_metadata=True), "compressed schema differs")
        require(reader.num_record_batches == len(batches), "compressed batch count differs")
        indices = range(len(batches))
        for index in (*reversed(indices), *indices):
            got = reader.get_batch(index)
            got.validate(full=True)
            want = batches[index]
            require(got.num_rows == want.num_rows and got.equals(want, check_metadata=True),
                    f"compressed random-access batch {index} differs")
    table = feather.read_table(io.BytesIO(compressed))
    require(table.equals(pa.Table.from_batches(batches, schema=schema), check_metadata=True),
            "Feather V2 table differs")
    # The probe independently requests batches in reverse before emitting
    # them in their original order. All ordinary File bytes must match.
    require(output(command, "file", compressed) == raw, "MoonBit reverse read-back differs")
    return kinds


def representative():
    # Generate the advisory's general shape without importing its raw buffers.
    size = 2048
    lengths = [0 if i % 16 == 1 else 2 for i in range(size)]
    offsets = [0]
    for length in lengths:
        offsets.append(offsets[-1] + length)
    count = offsets[-1]
    schema = pa.schema([
        pa.field("report_id", pa.int64(), nullable=False),
        pa.field("line_items", pa.list_(pa.field("entry", pa.struct([
            pa.field("item_id", pa.int64()),
            pa.field("status", pa.string(), metadata={b"language": b"ja"}),
            pa.field("flag", pa.bool_()),
        ]), metadata={b"entry": b""}))),
        pa.field("token", pa.uint8()),
    ], metadata={b"fixture": b"arrow-023"})
    details = pa.StructArray.from_arrays([
        pa.array([None if i % 19 == 0 else i for i in range(count)], type=pa.int64()),
        pa.array([None if i % 29 == 0 else "" if i % 31 == 0 else
                  "日本語の検査完了 / inspection complete " * 2 for i in range(count)]),
        pa.array([None if i % 13 == 0 else i % 2 == 0 for i in range(count)]),
    ], fields=list(schema[1].type.value_type),
        mask=pa.array([i % 17 == 0 for i in range(count)]))
    items = pa.ListArray.from_arrays(
        pa.array(offsets, type=pa.int32()), details, type=schema[1].type,
        mask=pa.array([i % 16 == 0 for i in range(size)]),
    )
    batch = pa.RecordBatch.from_arrays([
        pa.array(range(2**53 + 1, 2**53 + 1 + size), type=pa.int64()), items,
        pa.Array.from_buffers(pa.uint8(), size, [None, pa.py_buffer(Random(23).randbytes(size))]),
    ], schema=schema)
    batch.validate(full=True)
    return schema, [batch.slice(0, size // 2), batch.slice(size // 2)]


def scalar_feather():
    # Reproduce the pinned producer's JSON-to-default-Feather path.
    def row(index):
        if index % 101 == 0:
            readings = None
        elif index % 107 == 0:
            readings = []
        else:
            readings = [None if j == 5 and index % 3 == 0 else float(index % 8)
                        for j in range(40)]
        return {"window_id": index + 2**53, "readings": readings}

    rows = [row(i) for i in range(2048)]
    lines = b"".join((json.dumps(value, separators=(",", ":")) + "\n").encode() for value in rows)
    table = arrow_json.read_json(io.BytesIO(lines))
    schema = pa.schema([pa.field("window_id", pa.int64()), pa.field("readings", pa.list_(pa.float64()))])
    require(table.schema.equals(schema, check_metadata=True), "JSON schema differs")
    table.validate(full=True)
    require(table.to_pylist() == rows, "JSON values differ")
    sink = io.BytesIO()
    feather.write_feather(table, sink, chunksize=1024)
    source = sink.getvalue()
    require(len(source) == 37298 and hashlib.sha256(source).hexdigest() ==
            "11fe43eb4d937c9fe6fe5e4b4574ca32892f0cf135e476c3dfa48e4dd82b23b2",
            "PyArrow 26.0.1 default Feather bytes differ from the pinned producer")
    batches = table.to_batches(max_chunksize=1024)
    with pa.ipc.open_file(source) as reader:
        require(reader.num_record_batches == 2, "expected two source Feather batches")
        for index, batch in enumerate(batches):
            actual = reader.get_batch(index)
            actual.validate(full=True)
            require(actual.equals(batch, check_metadata=True), "source Feather batch differs")
    require_frames(source)
    check_nodes(source, batches)
    return source, schema, batches


def sliced_utf8():
    item = pa.field("item", pa.string(), metadata={b"leaf": b"\xff\0"})
    field = pa.field("items", pa.list_(item), metadata={b"parent": b"list"})
    schema = pa.schema([field], metadata={b"schema": b""})
    # The raw layout verifier checks both hidden strings, the null child,
    # and both sets of rebased offsets against the actual MoonBit slice.
    values = pa.array(["日本語", None, "hidden list " * 20, "another hidden", "", "tail"])
    column = pa.ListArray.from_arrays(
        [0, 2, 4, 4, 6], values, type=field.type, mask=pa.array([False, True, False, False]),
    )
    batch = pa.RecordBatch.from_arrays([column], schema=schema)
    return schema, [batch, batch.slice(2, 0)]


def verify_repeated_index(command, payload, schema, batches, expected_wire, footer):
    # One FileReader reads every index in reverse, then reads them all again
    # in forward order. Check physical values as well as logical equality.
    repeated = output(command, "file-repeat", payload)
    verify_output(repeated, "file", schema, batches[::-1] + batches, expected_wire)
    require(footer_metadata(repeated) == footer, "repeat read-back footer metadata differs")


def verify_scalar_lists(command):
    stream = load_payload(fixture="list")
    duck_schema = pa.schema([
        pa.field("label", pa.string()), pa.field("entries", pa.list_(pa.field("l", pa.int64()))),
    ])
    with pa.ipc.open_stream(stream) as reader:
        require(reader.schema.equals(duck_schema, check_metadata=True), "DuckDB List schema differs")
        batch, = list(reader)
    batch.validate(full=True)
    require(len(stream) == 624 and batch.to_pylist() == [
        {"label": "recent", "entries": [9007199254740993, None, -1]},
        {"label": "empty", "entries": []},
        {"label": "unknown", "entries": None},
    ], "DuckDB List source differs from the captured query")
    raw = output(command, "stream-to-file", stream)
    compressed = output(command, "stream-to-file-lz4", stream)
    expected_wire = wire_schema(stream, "stream")
    verify_file(command, compressed, raw, duck_schema, [batch], expected_wire, [])
    verify_repeated_index(command, compressed, duck_schema, [batch], expected_wire, [])

    schema, batches = sliced_utf8()
    expected_wire = wire_schema(make_file(schema, batches), "file")
    raw = written_payload(invoke(command, "write", "file-list-utf8"))
    compressed = written_payload(invoke(command, "write", "file-lz4-list-utf8"))
    footer = [[b"footer".hex(), b"\xff\0".hex()], [b"footer".hex(), ""]]
    kinds = verify_file(command, compressed, raw, schema, batches, expected_wire, footer)
    require(kinds == {"empty", "raw", "framed"}, "sliced List must exercise all storage kinds")
    verify_repeated_index(command, compressed, schema, batches, expected_wire, footer)

    source, schema, batches = scalar_feather()
    expected_wire = wire_schema(source, "file")
    footer = footer_metadata(source)
    raw = output(command, "file", source)
    compressed = output(command, "file-lz4", source)
    kinds = verify_file(command, compressed, raw, schema, batches, expected_wire, footer)
    require("framed" in kinds, "expected the List<Float64> file to use LZ4 frames")
    verify_repeated_index(command, source, schema, batches, expected_wire, footer)
    verify_repeated_index(command, compressed, schema, batches, expected_wire, footer)
    return len(compressed), len(raw)


def verify_large_list(command):
    schema, batches = direct_large_list_fixture()
    source = make_file(schema, batches)
    require_frames(source)
    expected_wire = wire_schema(source, "file")
    footer = [[b"footer".hex(), b"\xff\0".hex()], [b"footer".hex(), ""]]
    raw = written_payload(invoke(command, "write", "file-large-list-utf8"))
    compressed = written_payload(invoke(command, "write", "file-lz4-large-list-utf8"))
    kinds = verify_file(command, compressed, raw, schema, batches, expected_wire, footer)
    require(kinds == {"empty", "raw", "framed"}, "sliced LargeList must exercise all storage kinds")
    verify_repeated_index(command, compressed, schema, batches, expected_wire, footer)

    # Compare the PyArrow LZ4 re-export to the same independently checked
    # ordinary bytes, including the strings masked by the null parent.
    require(output(command, "file", source) == raw, "PyArrow LargeList physical data changed")
    compressed = output(command, "file-lz4", source)
    kinds = verify_file(command, compressed, raw, schema, batches, expected_wire, footer)
    require(kinds == {"empty", "raw", "framed"}, "re-export must exercise all storage kinds")


def struct_feather():
    # Reproduce the pinned JSON producer with a Struct and a List sibling.
    def row(index):
        device = None if index % 109 == 0 else {
            "code": f"D{index % 16:02d}",
            "offset": None if index % 11 == 0 else -(index % 31),
            "crew": index % 32,
        }
        if index % 101 == 0:
            readings = None
        elif index % 107 == 0:
            readings = []
        else:
            readings = [None if j == 5 and index % 3 == 0 else float(index % 8)
                        for j in range(40)]
        return {"event_id": index + 2**53, "device": device, "readings": readings}

    rows = [row(i) for i in range(2048)]
    lines = b"".join((json.dumps(value, separators=(",", ":")) + "\n").encode() for value in rows)
    table = arrow_json.read_json(io.BytesIO(lines))
    schema = pa.schema([
        pa.field("event_id", pa.int64()),
        pa.field("device", pa.struct([
            pa.field("code", pa.string()), pa.field("offset", pa.int64()), pa.field("crew", pa.int64()),
        ])),
        pa.field("readings", pa.list_(pa.float64())),
    ])
    require(table.schema.equals(schema, check_metadata=True), "Struct JSON schema differs")
    table.validate(full=True)
    require(table.to_pylist() == rows, "Struct JSON values differ")
    default = io.BytesIO()
    lz4 = io.BytesIO()
    feather.write_feather(table, default, chunksize=1024)
    feather.write_feather(table, lz4, chunksize=1024, compression="lz4")
    source = default.getvalue()
    require(source == lz4.getvalue() and len(source) == 49618 and hashlib.sha256(source).hexdigest() ==
            "c16e8817a182647c75c88b8f548671244c553c20a53383c86b213318659377fe",
            "default Feather differs from the pinned Struct producer")
    batches = table.to_batches(max_chunksize=1024)
    with pa.ipc.open_file(source) as reader:
        require(reader.num_record_batches == len(batches) == 2, "expected two Struct Feather batches")
        for index, batch in enumerate(batches):
            actual = reader.get_batch(index)
            actual.validate(full=True)
            require(actual.equals(batch, check_metadata=True), "source Struct Feather batch differs")
    require_frames(source)
    check_nodes(source, batches)
    return source, schema, batches


def verify_scalar_structs(command):
    # The capture helper canonicalized the two Int64 null slots in this Stream.
    stream, schema, batches = duckdb_struct_fixture()
    raw = output(command, "stream-to-file", stream)
    compressed = output(command, "stream-to-file-lz4", stream)
    expected_wire = wire_schema(stream, "stream")
    verify_file(command, compressed, raw, schema, batches, expected_wire, [])
    verify_repeated_index(command, compressed, schema, batches, expected_wire, [])

    # Construct the sliced array inside the probe to retain independent parent
    # and child offsets. The Python fixture supplies the expected selected bytes.
    schema, batches = sliced_struct()
    source = make_file(schema, batches)
    expected_wire = wire_schema(source, "file")
    raw = written_payload(invoke(command, "write", "file-struct"))
    compressed = written_payload(invoke(command, "write", "file-lz4-struct"))
    verify_file(command, compressed, raw, schema, batches, expected_wire, [])
    verify_repeated_index(command, compressed, schema, batches, expected_wire, [])

    # The PyArrow variant also carries ordered duplicate footer metadata.
    footer = footer_metadata(source)
    raw = output(command, "file", source)
    compressed = output(command, "file-lz4", source)
    verify_file(command, compressed, raw, schema, batches, expected_wire, footer)
    verify_repeated_index(command, source, schema, batches, expected_wire, footer)
    verify_repeated_index(command, compressed, schema, batches, expected_wire, footer)

    source, schema, batches = struct_feather()
    expected_wire = wire_schema(source, "file")
    footer = footer_metadata(source)
    raw = output(command, "file", source)
    compressed = output(command, "file-lz4", source)
    kinds = verify_file(command, compressed, raw, schema, batches, expected_wire, footer)
    require("framed" in kinds, "expected the Struct Feather re-export to use LZ4 frames")
    verify_repeated_index(command, source, schema, batches, expected_wire, footer)
    verify_repeated_index(command, compressed, schema, batches, expected_wire, footer)
    return len(compressed), len(raw)


def verify_struct_list_members(command):
    stream, schema, batches = duckdb_struct_list_fixture()
    raw = output(command, "stream-to-file", stream)
    compressed = output(command, "stream-to-file-lz4", stream)
    expected_wire = wire_schema(stream, "stream")
    require("raw" in verify_file(command, compressed, raw, schema, batches, expected_wire, []),
            "expected raw fallback for the small DuckDB-Wasm buffers")
    verify_repeated_index(command, compressed, schema, batches, expected_wire, [])

    for name, mixed in (("large-list", False), ("mixed-list", True)):
        schema, batches = struct_list_fixture(large=True, mixed=mixed, lz4=True)
        direct = f"file-lz4-struct-{name}"
        source = make_file(schema, batches)
        expected_wire = wire_schema(source, "file")
        footer = footer_metadata(source)
        require_frames(source)
        verify_repeated_index(command, source, schema, batches, expected_wire, footer)

        direct_file = written_payload(invoke(command, "write", direct))
        for compressed, raw, metadata in (
            (direct_file, output(command, "file", direct_file), []),
            (output(command, "file-lz4", source), output(command, "file", source), footer),
        ):
            kinds = verify_file(command, compressed, raw, schema, batches, expected_wire, metadata)
            require(kinds == {"empty", "raw", "framed"}, f"{name}: expected all storage kinds")
            first_body = next(record_bodies(compressed, True))
            require(first_body[-1][8:12] == b"\x04\x22\x4d\x18",
                    f"{name}: expected an LZ4 frame for the hidden string buffer")
            verify_repeated_index(command, compressed, schema, batches, expected_wire, metadata)

        source = make_file(schema, [])
        direct_schema = written_payload(invoke(command, "write", direct + "-schema"))
        verify_file(command, direct_schema, output(command, "file", direct_schema),
                    schema, [], expected_wire, [])
        verify_file(command, output(command, "file-lz4", source), output(command, "file", source),
                    schema, [], expected_wire, footer_metadata(source))


def verify_maps(command):
    stream, schema, batches = duckdb_map_fixture()
    raw = output(command, "stream-to-file", stream)
    compressed = output(command, "stream-to-file-lz4", stream)
    kinds = verify_file(command, compressed, raw, schema, batches, wire_schema(stream, "stream"), [])
    require("raw" in kinds, "expected DuckDB-Wasm Map to use raw fallback")
    verify_map_schema(compressed, "file", sorted_keys=False)

    schema, batches = map_fixture()
    source = make_file(schema, batches)
    require_frames(source)
    with pa.ipc.open_file(source) as reader:
        # PyArrow normalizes the Map child names in its in-memory schema.
        projected = reader.schema
        read_batches = [reader.get_batch(i) for i in range(reader.num_record_batches)]
    expected_wire = wire_schema(source, "file")
    compressed = output(command, "file-lz4", source)
    raw = output(command, "file", source)
    kinds = verify_file(command, compressed, raw, projected, read_batches,
                        expected_wire, footer_metadata(source))
    require(kinds == {"empty", "raw", "framed"}, "expected all Map buffer storage kinds")
    verify_map_schema(compressed, "file", sorted_keys=True)

    # The direct fixture offsets the Map, entries, keys and values
    # independently and uses a custom entries field name and metadata.
    expected_wire["fields"][0]["children"][0].update(
        name="組", metadata=[["656e7472696573", "fe"]],
    )
    compressed = written_payload(invoke(command, "write", "file-lz4-map"))
    raw = written_payload(invoke(command, "write", "file-map"))
    kinds = verify_file(command, compressed, raw, projected, read_batches, expected_wire, [])
    require(kinds == {"empty", "raw", "framed"},
            "direct Map needs empty buffers, raw fallback and LZ4 frames")
    verify_map_schema(compressed, "file", sorted_keys=True)

    required_value = pa.field("value", pa.bool_(), nullable=False)
    schema = pa.schema([pa.field("items", pa.map_(pa.string(), required_value))])
    source = make_file(schema, [])
    compressed = output(command, "file-lz4", source)
    require(compressed == output(command, "file", source), "schema-only Map File differs")
    verify_map_schema(compressed, "file", sorted_keys=False, nullable_value=False)


def verify(target):
    with TemporaryDirectory(prefix="arrow-ipc-lz4-list-struct-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)

        stream, schema, batches = duckdb_fixture()
        require(len(stream) == 688, "expected the pinned 688-byte DuckDB-Wasm Stream")
        raw = output(command, "stream-to-file", stream)
        compressed = output(command, "stream-to-file-lz4", stream)
        verify_file(command, compressed, raw, schema, batches, wire_schema(stream, "stream"), [])

        schema, batches = pyarrow_fixture()
        # Exercise three independent offsets in the actual writer input,
        # plus both a zero-row slice and a zero-row List without offsets.
        source = make_file(schema, batches)
        require_frames(source)
        raw = written_payload(invoke(command, "write", "file-list-struct"))
        compressed = written_payload(invoke(command, "write", "file-lz4-list-struct"))
        verify_file(command, compressed, raw, schema, batches, wire_schema(source, "file"), [])

        # PyArrow's compressed IPC File includes zero-row batches and duplicate
        # raw footer keys. Read it through both MoonBit File writer routes.
        raw = output(command, "file", source)
        compressed = output(command, "file-lz4", source)
        verify_file(command, compressed, raw, schema, batches,
                    wire_schema(source, "file"), footer_metadata(source))

        schema, batches = representative()
        sink = io.BytesIO()
        feather.write_feather(pa.Table.from_batches(batches), sink, version=2,
                              compression="lz4", chunksize=batches[0].num_rows)
        source = sink.getvalue()
        require_frames(source)
        check_nodes(source, batches)
        raw = output(command, "file", source)
        compressed = output(command, "file-lz4", source)
        kinds = verify_file(command, compressed, raw, schema, batches,
                            wire_schema(source, "file"), footer_metadata(source))
        require(kinds == {"empty", "raw", "framed"}, "expected all three buffer storage kinds")
        require(100 * len(compressed) <= 40 * len(raw), "synthetic LZ4 size exceeds 40%")
        scalar_compressed, scalar_raw = verify_scalar_lists(command)
        verify_large_list(command)
        struct_compressed, struct_raw = verify_scalar_structs(command)
        verify_struct_list_members(command)
        verify_maps(command)
    print(f"{target}: 688-byte DuckDB Stream, sliced masks, PyArrow IPC File and Feather V2 "
          f"both directions, synthetic {len(compressed)}/{len(raw)} bytes ({len(compressed) / len(raw):.2%})",
          flush=True)
    print(f"{target}: 624-byte DuckDB List<Int64>, sliced List<Utf8>, and pinned 2048-row "
          f"default Feather List<Float64>; {scalar_compressed}/{scalar_raw} output bytes", flush=True)
    print(f"{target}: sliced LargeList<Utf8> direct output and PyArrow LZ4 File roundtrip", flush=True)
    print(f"{target}: canonicalized 744-byte DuckDB Struct, sliced scalar Struct, and pinned "
          f"49,618-byte Struct + List Feather; {struct_compressed}/{struct_raw} output bytes", flush=True)
    print(f"{target}: DuckDB-Wasm Struct<List>, sliced Struct<LargeList> and mixed List widths "
          "match PyArrow IPC File and Feather V2", flush=True)
    print(f"{target}: DuckDB-Wasm and sliced Map match PyArrow IPC File and Feather V2", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    require(pa.__version__ == PYARROW_VERSION, f"expected PyArrow {PYARROW_VERSION}")
    require(f"moonc v{MOONC_VERSION} " in checked(["moon", "version", "--all"]),
            f"expected MoonBit compiler {MOONC_VERSION}")
    for target in (args.target,) if args.target else TARGETS:
        verify(target)
