#!/usr/bin/env python3
"""Verify nested dictionaries in MoonBit IPC and optionally save its DuckDB Stream."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION, reference
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from duckdb_wasm_reference import load_payload
from ipc_dictionary_writer_reference import encode, verify_messages
from ipc_file_nested_dictionary_reference import (
    duckdb_fixture, duckdb_frames, synthetic, verify_array, verify_body_frames, verify_file,
)
from ipc_schema import wire_schema
from typed_array_reference import build_probe


def roundtrip(command, route, source):
    return written_payload(invoke(command, "roundtrip", route, source))


def verify_stream(command, payload, source, schema, batches, ids, *, definitions=None):
    verify_messages(payload, "stream", ids, len(batches), dictionaries_before_batches=definitions)
    assert wire_schema(payload, "stream") == wire_schema(source, "stream")
    with pa.ipc.open_stream(payload) as reader:
        assert reader.schema.equals(schema, check_metadata=True)
        for actual, expected in zip(reader, batches, strict=True):
            actual.validate(full=True)
            assert actual.num_rows == expected.num_rows
            for column, original in zip(actual.columns, expected.columns, strict=True):
                verify_array(column, original)
    expected = reference(payload, "stream")
    assert invoke(command, "read", "stream", payload) == {"kind": "ok", "data": expected}
    assert roundtrip(command, "stream", payload) == payload


def verify(target, duckdb):
    with TemporaryDirectory(prefix="arrow-ipc-stream-nested-dictionary-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        schema, batches = duckdb_fixture(duckdb)
        imported = roundtrip(command, "stream", duckdb)
        verify_stream(command, imported, duckdb, schema, batches, [1, 3])
        assert verify_body_frames(imported, 0, duckdb_frames(moonbit=True)) == len(imported)

        batch = synthetic()
        schema = batch.schema
        ids = [4, 5, 2, 6]
        multi = [batch.slice(2, 0), batch, batch.slice(1, 2), batch.slice(4, 0)]
        for batches in (multi, [], [batch.slice(4, 0)], [batch.slice(2, 1)]):
            stream = encode(schema, batches, "stream")
            file = encode(schema, batches, "file")
            for source, stream_route, file_route in (
                (stream, "stream", "stream-to-file"),
                (file, "file-to-stream", "file"),
            ):
                verify_stream(command, roundtrip(command, stream_route, source),
                              stream, schema, batches, ids)
                output = roundtrip(command, file_route, source)
                verify_file(output, stream, schema, batches, ids)
                assert invoke(command, "read", "file", output) == {
                    "kind": "ok", "data": reference(output, "file"),
                }

        top = pa.DictionaryArray.from_arrays(batch.column(2).indices, pa.array(["new", "top", "level"]))
        replaced = batch.set_column(2, schema.field(2), top)
        batches = [batch.slice(0, 0), batch, replaced.slice(2, 1), replaced, batch]
        source = encode(schema, batches, "stream")
        output = roundtrip(command, "stream", source)
        verify_stream(command, output, source, schema, batches, ids,
                      definitions=[[(id_, None) for id_ in ids], [], [(2, None)], [], [(2, None)]])

        changed = synthetic(change=True)
        for selected in (changed, changed.slice(1, 1), changed.slice(2, 1), changed.slice(0, 0)):
            source = encode(schema, [batch, selected], "stream")
            assert invoke(command, "roundtrip", "stream", source) == {
                "kind": "unsupported", "stage": "roundtrip",
                "reason": "IPC writer requires stable dictionaries across batches",
            }

        for route in ("stream-deltas", "stream-to-file-lz4"):
            result = invoke(command, "roundtrip", route, duckdb)
            assert (result["kind"], result["stage"]) == ("unsupported", "roundtrip")
        enum = pa.dictionary(pa.int8(), pa.string())
        empty = pa.record_batch(
            [pa.array([[], None], type=pa.list_(pa.struct([("status", enum)])))],
            names=["cases"],
        )
        batches = [empty.slice(0, 0), empty]
        source = encode(empty.schema, batches, "stream")
        verify_stream(command, roundtrip(command, "stream", source),
                      source, empty.schema, batches, [1])

        list_schema = pa.schema([("cases", pa.list_(enum))])
        source = encode(list_schema, [], "stream")
        output = roundtrip(command, "stream", source)
        with pa.ipc.open_stream(output) as reader:
            assert reader.schema.equals(list_schema, check_metadata=True)
            assert list(reader) == []

        for kind in (pa.struct([("status", enum)]),
                     pa.list_(pa.struct([("deeper", pa.list_(enum))])),
                     pa.large_list(pa.struct([("status", enum)])),
                     pa.list_(pa.struct([("status", pa.dictionary(pa.int8(), pa.large_string()))]))):
            source = encode(pa.schema([("outside_scope", kind)]), [], "stream")
            assert invoke(command, "roundtrip", "stream", source)["kind"] == "unsupported"
        health_check(command)
    print(f"{target}: direct File/Stream compatibility, exact nested buffers and IDs, "
          "zero/empty, mixed replacement and scope refusals passed", flush=True)
    return imported


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--browser-input", type=Path, help="save untouched MoonBit Stream to a new file")
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    source = load_payload(fixture="nested-enum")
    first = None
    for target in ((args.target,) if args.target else TARGETS):
        output = verify(target, source)
        if first is None:
            first = output
        assert output == first
    if args.browser_input:
        with args.browser_input.open("xb") as stream:
            stream.write(first)


if __name__ == "__main__":
    main()
