#!/usr/bin/env python3
"""Audit DuckDB's raw ENUM capture and verify ordinary File nested dictionaries."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_dictionary_writer_reference import encode, field_dictionary_ids, index_bytes, scalar, verify_messages
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from typed_array_reference import build_probe


def numbers(fmt, *values):
    return struct.pack("<" + str(len(values)) + fmt, *values)


def pairs(buf, table, field):
    vector = buf.ref(table, field)
    count = buf.unpack("<I", vector)
    buf.checked_range(vector + 4, 16 * count)
    return list(struct.iter_unpack("<qq", buf.data[vector + 4:vector + 4 + 16 * count]))


def verify_body_frames(payload, offset, expected):
    for tag, dictionary_id, nodes, chunks in expected:
        marker, size = struct.unpack_from("<ii", payload, offset)
        assert marker == -1 and size > 0 and size % 8 == 0
        start = offset + 8 + size
        buf = SchemaBuffer(payload[offset + 8:start])
        message = buf.root()
        assert scalar(buf, message, 1, "<B") == tag
        length = scalar(buf, message, 3, "<q")
        header = buf.ref(message, 2)
        body = payload[start:start + length]
        if tag == 1:
            assert body == b""
        else:
            if tag == 2:
                assert scalar(buf, header, 0, "<q") == dictionary_id
                assert scalar(buf, header, 2, "<B") == 0
                header = buf.ref(header, 1)
            assert scalar(buf, header, 0, "<q") == nodes[0][0]
            assert buf.ref(header, 3) is None
            assert pairs(buf, header, 1) == nodes
            descriptors = []
            expected_body = bytearray()
            for chunk in chunks:
                descriptors.append((len(expected_body), len(chunk)))
                expected_body.extend(chunk)
                expected_body.extend(bytes(-len(chunk) % 8))
            assert pairs(buf, header, 2) == descriptors
            assert body == expected_body
        offset = start + length
    assert payload[offset:offset + 8] == b"\xff" * 4 + bytes(4)
    return offset + 8


def duckdb_frames(*, moonbit):
    nonnull = b"" if moonbit else b"\xff"
    return [
        (1, None, [], []),
        (2, 1 if moonbit else 0, [(3, 0)], [nonnull, numbers("i", 0, 5, 7, 9), b"JapanEUUS"]),
        (2, 3 if moonbit else 1, [(3, 0)], [nonnull, numbers("i", 0, 4, 10, 18), b"openclosedarchived"]),
        (3, None, [(3, 0), (3, 0), (3, 1), (2, 0), (2, 0), (2, 0)], [
            nonnull, numbers("i", 1, 2, 3), nonnull, b"\x00\x01\x02",
            b"\x03" if moonbit else b"\xfb", numbers("i", 0, 2, 2, 2),
            nonnull, nonnull, b"\x00\x01", nonnull, numbers("q", 9007199254740993, 0),
        ]),
    ]


def duckdb_fixture(payload):
    (buf, table), = schema_tables(payload, "stream")
    assert list(field_dictionary_ids(buf, buf.vector(table, 1))) == [0, 1]
    assert buf.unpack("<I", buf.ref(table, 3)) == 0  # Explicitly empty features.
    assert verify_body_frames(payload, 0, duckdb_frames(moonbit=False)) == len(payload)
    enum = pa.dictionary(pa.uint8(), pa.string())
    schema = pa.schema([
        pa.field("id", pa.int32()), pa.field("region", enum),
        pa.field("cases", pa.list_(pa.field("l", pa.struct([
            pa.field("status", enum), pa.field("cost", pa.int64()),
        ])))),
    ])
    with pa.ipc.open_stream(payload) as reader:
        assert reader.schema.equals(schema, check_metadata=True)
        batch, = reader
    assert batch.to_pylist() == [
        {"id": 1, "region": "Japan", "cases": [
            {"status": "open", "cost": 9007199254740993}, {"status": "closed", "cost": 0},
        ]},
        {"id": 2, "region": "EU", "cases": []},
        {"id": 3, "region": "US", "cases": None},
    ]
    return schema, [batch]


def synthetic(*, change=False):
    def dictionary(dtype, indices, words, *, ordered=False, validity=None):
        indices = pa.Array.from_buffers(dtype, len(indices), [
            pa.py_buffer(validity) if validity is not None else None,
            pa.py_buffer(numbers("b" if dtype == pa.int8() else "h", *indices)),
        ])
        return pa.DictionaryArray.from_arrays(indices, words, ordered=ordered)

    # Prefix and suffix in dictionary backing, valid empty text, and null text.
    words = pa.array(["prefix", "", None, "日本語", "suffix"]).slice(1, 3)
    other_words = pa.array(["prefix", "β", "α", "suffix"]).slice(1, 2)
    different = pa.array([None, "", "日本語"]) if change else words
    left = dictionary(pa.int8(), [2, 2, 1, 0, -99, 2, 1], different,
                      ordered=True, validity=b"\x6f")
    right = dictionary(pa.int16(), [0, 0, 1, 1, 0, 1, 0], other_words)
    label = pa.field("state", left.type, metadata={b"leaf": b"\xfe"})
    sibling = pa.field("phase", right.type)
    cost = pa.field("cost", pa.int64(), nullable=False)
    values = pa.array([0, 11, 22, 33, 9007199254740993, 55, 66], type=pa.int64())
    records = pa.StructArray.from_arrays(
        [left, right, values], fields=[label, sibling, cost],
        mask=pa.array([False, True, False, False, False, False, False]),
    )
    other = pa.StructArray.from_arrays([right], fields=[pa.field("state", right.type)])
    starts = [0, 1, 3, 4, 4, 6, 7]
    mask = pa.array([False, False, True, False, False, False])
    first_kind = pa.list_(pa.field("entry", records.type, metadata={b"entry": b""}))
    other_kind = pa.list_(pa.field("entry", other.type))
    first = pa.ListArray.from_arrays(starts, records, type=first_kind, mask=mask).slice(1, 4)
    last = pa.ListArray.from_arrays(starts, other, type=other_kind, mask=mask).slice(1, 4)
    top = dictionary(pa.int8(), [1, 0, 1, 0], pa.array(["top", "level"]))
    schema = pa.schema([
        pa.field("items", first_kind, metadata={b"list": b"list"}),
        pa.field("marker", pa.int32()), pa.field("top", top.type), pa.field("items2", other_kind),
    ], metadata={b"schema": b"\x00"})
    return pa.RecordBatch.from_arrays([first, pa.array([10, 11, 12, 13], type=pa.int32()), top, last],
                                      schema=schema)


def verify_array(actual, expected):
    assert actual.type == expected.type and len(actual) == len(expected)
    assert actual.is_valid().equals(expected.is_valid())
    if isinstance(actual, pa.ListArray):
        first, end = expected.offsets[0].as_py(), expected.offsets[-1].as_py()
        assert actual.offsets.to_pylist() == [value.as_py() - first for value in expected.offsets]
        verify_array(actual.values, expected.values.slice(first, end - first))
    elif isinstance(actual, pa.StructArray):
        for index in range(actual.type.num_fields):
            verify_array(actual.field(index), expected.field(index))
    elif isinstance(actual, pa.DictionaryArray):
        assert actual.indices.equals(expected.indices)
        assert actual.dictionary.equals(expected.dictionary)
        if len(actual):
            assert index_bytes(actual.indices) == index_bytes(expected.indices)
    else:
        assert actual.equals(expected)


def verify_file(payload, source, schema, batches, ids, *, footer_metadata=()):
    verify_messages(payload, "file", ids, len(batches))
    assert wire_schema(payload, "file") == wire_schema(source, "stream")
    (footer, _), _ = schema_tables(payload, "file")
    assert footer.metadata(footer.root(), 4) == [
        [key.hex(), value.hex()] for key, value in footer_metadata
    ]
    with pa.ipc.open_file(payload) as reader:
        assert reader.schema.equals(schema, check_metadata=True)
        assert reader.num_record_batches == len(batches)
        for index in reversed(range(len(batches))):
            result = reader.get_batch(index)
            result.validate(full=True)
            assert result.num_rows == batches[index].num_rows
            for actual, expected in zip(result.columns, batches[index].columns, strict=True):
                verify_array(actual, expected)


def verify(target, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-nested-dictionary-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)

        schema, batches = duckdb_fixture(duckdb)
        output = written_payload(invoke(command, "roundtrip", "stream-to-file", duckdb))
        verify_file(output, duckdb, schema, batches, [1, 3])
        footer_length = struct.unpack_from("<i", output, len(output) - 10)[0]
        assert verify_body_frames(output, 8, duckdb_frames(moonbit=True)) == len(output) - 10 - footer_length
        for route in ("stream-deltas", "stream-to-file-lz4"):
            refused = invoke(command, "roundtrip", route, duckdb)
            assert (refused["kind"], refused["stage"]) == ("unsupported", "roundtrip")

        batch = synthetic()
        schema = batch.schema
        multi = [batch.slice(2, 0), batch, batch.slice(1, 2), batch.slice(4, 0)]
        for batches in (multi, [], [batch.slice(4, 0)]):
            source = encode(schema, batches, "stream")
            output = written_payload(invoke(command, "roundtrip", "stream-to-file", source))
            verify_file(output, source, schema, batches, [4, 5, 2, 6])
            assert written_payload(invoke(command, "roundtrip", "file", output)) == output
        metadata = [(b"footer", b""), (b"footer", b"\x00")]
        source = encode(schema, multi, "file", metadata=pa.KeyValueMetadata(metadata))
        output = written_payload(invoke(command, "roundtrip", "file", source))
        verify_file(output, encode(schema, multi, "stream"), schema, multi, [4, 5, 2, 6],
                    footer_metadata=metadata)

        changed = synthetic(change=True)
        for batches in ([batch, changed], [batch, changed.slice(0, 0)]):
            source = encode(schema, batches, "stream")
            refused = invoke(command, "roundtrip", "stream-to-file", source)
            assert refused == {
                "kind": "unsupported", "stage": "roundtrip",
                "reason": "IPC writer requires stable dictionaries across batches",
            }
        health_check(command)
    print(f"{target}: DuckDB buffer audit, PyArrow reverse access, 4 independent IDs, "
          "schema-only/zero rows, and replacement/scope refusals passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    payload = load_payload(fixture="nested-enum")
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, payload)


if __name__ == "__main__":
    main()
