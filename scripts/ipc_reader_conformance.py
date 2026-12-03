#!/usr/bin/env python3
"""Measure the product IPC Reader against the pinned Arrow corpus."""

import argparse
from bisect import bisect_right
from collections import Counter
import hashlib
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import feather, types as at

from arrow_reference import (
    PYARROW_VERSION, ipc_bytes, missing_metadata_smoke, reference, scalar_value, type_descriptor,
)
from conformance import (
    DATA, MOONC_VERSION, ROOT, TARGETS, UPSTREAMS, checked, classify_read, fetch, health_check,
    invoke, json_report, load_cases, load_inputs,
)
from ipc_schema import SchemaBuffer, schema_tables
from typed_array_reference import build_probe


LZ4_CASES = {
    f"data/arrow-ipc-stream/integration/2.0.0-compression/{name}.{extension}"
    for name in ("generated_lz4", "generated_uncompressible_lz4")
    for extension in ("arrow_file", "stream")
}

ZSTD_CASES = {
    f"data/arrow-ipc-stream/integration/2.0.0-compression/{name}.{extension}"
    for name in ("generated_zstd", "generated_uncompressible_zstd")
    for extension in ("arrow_file", "stream")
}

GROUPS = (
    ("公式正常系", "compare", ("PASS", "FAIL", "UNSUPPORTED")),
    ("クラッシュ回帰", "regression", ("Decoded", "Invalid", "Unsupported", "LimitExceeded", "FAIL")),
    ("将来メタデータバージョン", "reject-version", ("PASS", "FAIL")),
)


def field_model(field, wire):
    physical = field.type
    if isinstance(physical, pa.BaseExtensionType):
        physical = physical.storage_type
    child_type = physical.value_type if at.is_dictionary(physical) else physical
    return {
        "name": wire["name"],
        "type": type_descriptor(physical),
        "nullable": field.nullable,
        "metadata": wire["metadata"],
        "children": [field_model(child_type.field(i), raw)
                     for i, raw in zip(range(child_type.num_fields), wire["children"], strict=True)],
    }


def value_model(array, index):
    if at.is_union(array.type):
        # PyArrow's UnionScalar loses the selected type code for null children;
        # type_codes also ignores the parent offset on sliced arrays.
        position = array.offset + index
        buffers = array.buffers()
        code = struct.unpack_from("=b", buffers[1], position)[0]
        child = array.field(array.type.type_codes.index(code))
        child_index = (struct.unpack_from("=i", buffers[2], position * 4)[0]
                       if array.type.mode == "dense" else index)
        return [code, value_model(child, child_index)]
    if isinstance(array, pa.ExtensionArray):
        return value_model(array.storage, index)
    if at.is_dictionary(array.type):
        key = array.indices[index].as_py()
        return None if key is None else value_model(array.dictionary, key)
    if at.is_run_end_encoded(array.type):
        run = bisect_right(array.run_ends, array.offset + index, key=lambda end: end.as_py())
        return value_model(array.values, run)
    value = array[index]
    if not value.is_valid:
        return None
    if isinstance(value, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar,
                          pa.ListViewScalar, pa.LargeListViewScalar, pa.MapScalar)):
        return column_model(value.values)
    if at.is_struct(value.type):
        return [value_model(array.field(i), index) for i in range(value.type.num_fields)]
    if at.is_decimal(value.type):
        signed, digits, _ = value.as_py().as_tuple()
        return ("-" if signed else "") + "".join(map(str, digits))
    if str(value.type) == "month_day_nano_interval":
        parts = value.as_py()
        return [parts.months, parts.days, str(parts.nanoseconds)]
    return scalar_value(value)


def column_model(array):
    return [value_model(array, i) for i in range(len(array))]


def smoke_product(command):
    entries = pa.KeyValueMetadata([(b"k", b"a"), (b"k", b""), (b"", b"empty")])
    schema = pa.schema([pa.field("value", pa.int64(), metadata=entries)], metadata=entries)
    batches = [pa.RecordBatch.from_arrays([pa.array(values, type=pa.int64())], schema=schema)
               for values in ([-(2**63), None], [2**63 - 1])]
    for file_format in ("file", "stream"):
        payload = ipc_bytes(schema, batches, file_format)
        expected = reference(payload, file_format, column_reader=column_model, field_reader=field_model)
        measured = classify_read("compare", invoke(command, "read", file_format, payload), expected)
        if measured["status"] != "PASS":
            raise ValueError(f"{file_format}: product smoke test failed: {measured}")
        payload, expected = missing_metadata_smoke(file_format)
        measured = classify_read("compare", invoke(command, "read", file_format, payload), expected)
        if measured["status"] != "PASS":
            raise ValueError(f"{file_format}: missing-value metadata smoke test failed: {measured}")

    # Arrow writes a full dictionary replacement between these stream batches.
    dtype = pa.dictionary(pa.int8(), pa.string())
    dictionary_schema = pa.schema([pa.field("dictionary", dtype)])
    dictionaries = []
    for values in (["before", None], ["after", "new"]):
        column = pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), pa.array(values))
        dictionaries.append(pa.RecordBatch.from_arrays([column], schema=dictionary_schema))
    payload = ipc_bytes(dictionary_schema, dictionaries, "stream")
    expected = reference(payload, "stream", column_reader=column_model, field_reader=field_model)
    measured = classify_read("compare", invoke(command, "read", "stream", payload), expected)
    if measured["status"] != "PASS":
        raise ValueError(f"dictionary replacement smoke test failed: {measured}")

    smoke_dictionary_before_definition(command)
    smoke_timestamp_empty_timezone(command)
    smoke_union_variants(command)
    smoke_feather_v2(command)


def smoke_dictionary_before_definition(command):
    value_type = pa.list_(pa.string())
    dtype = pa.dictionary(pa.int8(), value_type)
    schema = pa.schema([pa.field("dictionary", dtype)])

    def batch(indices, values):
        column = pa.DictionaryArray.from_arrays(pa.array(indices, type=pa.int8()),
                                                pa.array(values, type=value_type))
        return pa.RecordBatch.from_arrays([column], schema=schema)

    for initial_indices in ([], [None, None]):
        payload = ipc_bytes(schema, [batch(initial_indices, []), batch([0], [["later"]])], "stream")
        expected = reference(payload, "stream", column_reader=column_model, field_reader=field_model)
        messages = list(pa.ipc.MessageReader.open_stream(payload))
        if [message.type for message in messages] != [
            "schema", "dictionary", "record batch", "dictionary", "record batch",
        ]:
            raise ValueError("unexpected pre-definition dictionary test layout")
        # A record batch with no live keys needs no dictionary definition.
        payload = b"".join(message.serialize().to_pybytes() for message in [messages[0], *messages[2:]])
        measured = classify_read("compare", invoke(command, "read", "stream", payload), expected)
        if measured["status"] != "PASS":
            raise ValueError(f"dictionary-before-definition smoke test failed: {measured}")
        validated = invoke(command, "regression", "stream", payload)
        if validated["kind"] != "ok":
            raise ValueError(f"dictionary-before-definition full validation failed: {validated}")

    payload = ipc_bytes(schema, [batch([0], [["defined"]])], "stream")
    messages = list(pa.ipc.MessageReader.open_stream(payload))
    payload = b"".join(message.serialize().to_pybytes() for message in messages
                       if message.type != "dictionary")
    rejected = invoke(command, "regression", "stream", payload)
    if (rejected["kind"], rejected.get("stage"), rejected.get("reason")) != (
        "invalid", "decode", "missing IPC dictionary batch",
    ):
        raise ValueError(f"live dictionary key without a definition was not rejected: {rejected}")


def smoke_timestamp_empty_timezone(command):
    # Use a different unit for the named zone so FlatBuffers does not share its vtable.
    schema = pa.schema([
        ("explicit_empty", pa.timestamp("ms", tz="UTC")),
        ("implicit_empty", pa.timestamp("ms")),
        ("with_zone", pa.timestamp("s", tz="UTC")),
    ])
    batch = pa.RecordBatch.from_arrays([pa.array([0, None], type=field.type) for field in schema], schema=schema)
    for file_format in ("file", "stream"):
        payload = bytearray(ipc_bytes(schema, [batch], file_format))
        for index, (buf, table) in enumerate(schema_tables(payload, file_format)):
            field = next(buf.vector(table, 1))
            timestamp = buf.ref(field, 3)
            if buf.string(timestamp, 1) != b"UTC":
                raise ValueError("timestamp smoke test has no timezone to rewrite")
            if index == 0:
                # Keep the field present, but encode an empty FlatBuffer string.
                zone = buf.ref(timestamp, 1)
                struct.pack_into("<IB", buf.data, zone, 0, 0)
            else:
                # The file header omits the same timezone that the footer spells empty.
                vtable = timestamp - buf.unpack("<i", timestamp)
                struct.pack_into("<H", buf.data, vtable + 6, 0)
        payload = bytes(payload)
        expected = reference(payload, file_format, column_reader=column_model, field_reader=field_model)
        if [field["type"][2] for field in expected["schema"]["fields"]] != [None, None, "UTC"]:
            raise ValueError("timestamp smoke test normalized the wrong timezone")
        measured = classify_read("compare", invoke(command, "read", file_format, payload), expected)
        if measured["status"] != "PASS":
            raise ValueError(f"{file_format}: empty timezone smoke test failed: {measured}")


def smoke_union_variants(command):
    codes = pa.array([5, 19, 5, 19], type=pa.int8())
    names, type_codes = ["left", "right"], [5, 19]
    dense = pa.UnionArray.from_dense(
        codes, pa.array([0, 0, 1, 1], type=pa.int32()),
        [pa.array([42, None]), pa.array([42, None])], field_names=names, type_codes=type_codes,
    )
    sparse = pa.UnionArray.from_sparse(
        codes, [pa.array([42, None, None, None]), pa.array([None, 42, None, None])],
        field_names=names, type_codes=type_codes,
    )
    nested = pa.ListArray.from_arrays(pa.array([0, 2, 4], type=pa.int32()), sparse)
    union_batch = pa.RecordBatch.from_arrays([dense, sparse], names=["dense", "sparse"])
    nested_batch = pa.RecordBatch.from_arrays([nested], names=["nested_sparse"])
    variants = [[5, "42"], [19, "42"], [5, None], [19, None]]
    for file_format in ("file", "stream"):
        for batch, expected_columns in (
            (union_batch, [variants, variants]), (nested_batch, [[variants[:2], variants[2:]]]),
        ):
            payload = ipc_bytes(batch.schema, [batch], file_format)
            expected = reference(payload, file_format, column_reader=column_model, field_reader=field_model)
            if expected["batches"][0]["columns"] != expected_columns:
                raise ValueError("union smoke test did not preserve variant codes")
            measured = classify_read("compare", invoke(command, "read", file_format, payload), expected)
            if measured["status"] != "PASS":
                raise ValueError(f"{file_format}: union variant smoke test failed: {measured}")


def first_file_batch(payload):
    # Footer.recordBatches starts with a vector of inline Block structs. The
    # first field of a Block is its absolute offset in the IPC File.
    (footer, _), _ = schema_tables(payload, "file")
    blocks = footer.ref(footer.root(), 3)
    if blocks is None or footer.unpack("<I", blocks) != 1:
        raise ValueError("expected one Feather record batch")
    offset = footer.unpack("<q", blocks + 4)
    message = pa.ipc.read_message(pa.BufferReader(payload[offset:]))
    if message.type != "record batch":
        raise ValueError("expected Feather record batch message")
    header = SchemaBuffer(memoryview(message.metadata))
    return header, header.ref(header.root(), 2), memoryview(message.body)


def smoke_feather_v2(command):
    # The public Feather API defaults to LZ4 when available. With a repeated
    # UTF-8 column this should include at least one actually compressed buffer.
    table = pa.table({
        "id": pa.array([9007199254740993, None, 2] * 128, type=pa.int64()),
        "label": pa.array(["日本語", "", None] * 128, type=pa.string()),
        "time": pa.array([1767323045123456, -1, None] * 128, type=pa.timestamp("us")),
        "category": pa.array(["分類", "", None] * 128, type=pa.string()).dictionary_encode(),
    })
    sink = pa.BufferOutputStream()
    feather.write_feather(table, sink, version=2)
    compressed = sink.getvalue().to_pybytes()
    header, batch, body = first_file_batch(compressed)
    compression = header.ref(batch, 3)
    if compression is None:
        raise ValueError("PyArrow Feather V2 default did not use compression")
    for slot in (0, 1):  # LZ4_FRAME, BUFFER (both zero/default)
        field = header.slot(compression, slot)
        if field is not None and header.unpack("<B", field) != 0:
            raise ValueError("PyArrow Feather V2 default was not LZ4_FRAME/BUFFER")
    buffers = header.ref(batch, 2)
    count = header.unpack("<I", buffers)
    header.checked_range(buffers + 4, count * 16)
    ranges = [struct.unpack_from("<qq", header.data, buffers + 4 + index * 16)
              for index in range(count)]
    if not any(size >= 12 and body[offset + 8:offset + 12] == b"\x04\x22\x4d\x18"
               for offset, size in ranges):
        raise ValueError("PyArrow Feather V2 did not include an LZ4 frame")

    sink = pa.BufferOutputStream()
    feather.write_feather(table, sink, compression="uncompressed", version=2)
    uncompressed = sink.getvalue().to_pybytes()
    header, batch, _ = first_file_batch(uncompressed)
    if header.ref(batch, 3) is not None:
        raise ValueError("expected explicitly uncompressed Feather V2 reference")
    expected = reference(uncompressed, "file", column_reader=column_model, field_reader=field_model)
    if reference(compressed, "file", column_reader=column_model, field_reader=field_model) != expected:
        raise ValueError("PyArrow Feather V2 compressed data differs from the uncompressed data")
    for mode, payload in (("read", uncompressed), ("read-lz4", compressed)):
        measured = classify_read("compare", invoke(command, mode, "file", payload), expected)
        if measured["status"] != "PASS":
            raise ValueError(f"PyArrow Feather V2 {mode} smoke test failed: {measured}")

    smoke_zstd(command, table, uncompressed)


def smoke_zstd(command, table, uncompressed_file):
    sink = pa.BufferOutputStream()
    feather.write_feather(table, sink, compression="zstd", version=2)
    compressed_file = sink.getvalue().to_pybytes()

    def write_stream(compression):
        sink = pa.BufferOutputStream()
        options = pa.ipc.IpcWriteOptions(compression=compression)
        with pa.ipc.new_stream(sink, table.schema, options=options) as writer:
            writer.write_table(table)
        return sink.getvalue().to_pybytes()

    for file_format, compressed, uncompressed in (
        ("file", compressed_file, uncompressed_file),
        ("stream", write_stream("zstd"), write_stream(None)),
    ):
        if file_format == "file":
            header, batch, body = first_file_batch(compressed)
        else:
            message, = [message for message in pa.ipc.MessageReader.open_stream(compressed)
                        if message.type == "record batch"]
            header = SchemaBuffer(memoryview(message.metadata))
            batch = header.ref(header.root(), 2)
            body = memoryview(message.body)

        compression = header.ref(batch, 3)
        if compression is None:
            raise ValueError(f"{file_format}: missing ZSTD compression metadata")
        codec = header.slot(compression, 0)
        method = header.slot(compression, 1)
        if (codec is None or header.unpack("<B", codec) != 1
                or (method is not None and header.unpack("<B", method) != 0)):
            raise ValueError(f"{file_format}: expected ZSTD/BUFFER")
        buffers = header.ref(batch, 2)
        count = header.unpack("<I", buffers)
        header.checked_range(buffers + 4, count * 16)
        ranges = (struct.unpack_from("<qq", header.data, buffers + 4 + index * 16)
                  for index in range(count))
        if not any(size >= 12 and 0 <= offset <= offset + size <= len(body)
                   and struct.unpack_from("<q", body, offset)[0] >= 0
                   and body[offset + 8:offset + 12].tobytes() == bytes.fromhex("28b52ffd")
                   for offset, size in ranges):
            raise ValueError(f"{file_format}: PyArrow did not write a ZSTD frame")

        expected = reference(uncompressed, file_format, column_reader=column_model,
                             field_reader=field_model)
        if reference(compressed, file_format, column_reader=column_model,
                     field_reader=field_model) != expected:
            raise ValueError(f"{file_format}: PyArrow ZSTD data differs from uncompressed data")
        for mode, payload in (("read", uncompressed), ("read-zstd", compressed)):
            measured = classify_read("compare", invoke(command, mode, file_format, payload), expected)
            if measured["status"] != "PASS":
                raise ValueError(f"{file_format}: {mode} smoke test failed: {measured}")


def measure(target, inputs):
    with TemporaryDirectory(prefix="arrow-ipc-reader-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        smoke_product(command)
        results = []
        for case, payload, expected in inputs:
            expectation = case["expectation"]
            if expectation != "compare":
                mode = "regression"
            elif case["id"] in LZ4_CASES:
                mode = "read-lz4"
            elif case["id"] in ZSTD_CASES:
                mode = "read-zstd"
            else:
                mode = "read"
            measured = classify_read(expectation, invoke(command, mode, case["format"], payload), expected)
            results.append({"id": case["id"], "read": measured})
        health_check(command)
    return {
        "target": target, "reader": "f4ah6o/arrow", "compiler": MOONC_VERSION, "pyarrow": PYARROW_VERSION,
        "corpus_revision": UPSTREAMS["arrow-testing"][1],
        "manifest_sha256": hashlib.sha256((DATA / "manifest.tsv").read_bytes()).hexdigest(),
        "cases": results,
    }


def report(artifacts, cases):
    expectation_by_id = {case["id"]: case["expectation"] for case in cases}
    lines = [
        "# 製品 IPC Reader の互換性",
        "",
        "判定は PyArrow との値・スキーマ照合と、異常入力に対する Reader の動作に基づく。",
        "MoonArrow の測定結果は参照ベースラインに記録する。 [MoonArrow の参照ベースライン](CONFORMANCE.md)",
        "",
        f"- MoonBit コンパイラ `{MOONC_VERSION}`",
        f"- PyArrow `{PYARROW_VERSION}`",
        f"- arrow-testing `{UPSTREAMS['arrow-testing'][1]}`",
    ]
    for title, expectation, states in GROUPS:
        lines += [
            "", f"## {title}", "",
            "| Target | Total | " + " | ".join(states) + " |",
            "| --- | " + " | ".join(["---:"] * (len(states) + 1)) + " |",
        ]
        expected_count = sum(case["expectation"] == expectation for case in cases)
        for target, artifact in artifacts.items():
            outcomes = Counter(
                row["read"].get("outcome", row["read"]["status"])
                for row in artifact["cases"] if expectation_by_id[row["id"]] == expectation
            )
            if outcomes.total() != expected_count or outcomes.keys() - set(states):
                raise ValueError(f"{target}: incomplete or invalid {expectation} results")
            lines.append("| " + " | ".join(map(str, [target, expected_count, *(outcomes[s] for s in states)])) + " |")
    lines += [
        "", "Decoded はデコードと完全検証を通過したケース。",
        "Invalid、Unsupported、LimitExceeded はデコード中の型付き拒否。",
        "", "ケース別の結果は [製品ベースライン](conformance/ipc-baseline/) に記録する。",
    ]
    return "\n".join(lines) + "\n"


def checked_artifact(target, artifact, cases):
    if artifact["target"] != target or [row["id"] for row in artifact["cases"]] != [case["id"] for case in cases]:
        raise ValueError(f"{target}: unexpected target or missing cases")


def run(args):
    if pa.__version__ != PYARROW_VERSION:
        raise ValueError(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    cases = load_cases()
    targets = (args.target,) if args.target else TARGETS
    args.output.mkdir(parents=True, exist_ok=True)
    if not args.collect:
        if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
            raise ValueError(f"expected MoonBit compiler {MOONC_VERSION}")
        args.cache.mkdir(parents=True, exist_ok=True)
        inputs = []
        for case, payload in load_inputs(fetch(args.cache.resolve(), "arrow-testing"), cases):
            expected = None
            if case["expectation"] == "compare":
                expected = reference(payload, case["format"], case["legacy_columns"],
                                     column_reader=column_model, field_reader=field_model)
            inputs.append((case, payload, expected))
    artifacts = {}
    for target in targets:
        path = args.output / f"{target}.json"
        if args.collect:
            artifact = json.loads(path.read_text())
        else:
            print(f"Measuring product IPC Reader on {target}", flush=True)
            artifact = measure(target, inputs)
            path.write_text(json_report(artifact), encoding="utf-8")
        checked_artifact(target, artifact, cases)
        if args.check:
            baseline = json.loads((DATA / "ipc-baseline" / path.name).read_text())
            if artifact != baseline:
                raise ValueError(f"{target}: product IPC Reader baseline differs")
        artifacts[target] = artifact
    if not args.target:
        markdown = report(artifacts, cases)
        (args.output / "IPC_READER_CONFORMANCE.md").write_text(markdown, encoding="utf-8")
        if args.check and markdown != (ROOT / "IPC_READER_CONFORMANCE.md").read_text():
            raise ValueError("generated product IPC report differs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--target", choices=TARGETS)
    mode.add_argument("--collect", action="store_true")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--cache", type=Path, default=ROOT / ".conformance")
    parser.add_argument("--output", type=Path, default=ROOT / ".conformance" / "ipc-reader")
    run(parser.parse_args())
