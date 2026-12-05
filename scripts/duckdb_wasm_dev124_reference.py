#!/usr/bin/env python3
"""Compare the archived dev124 DuckDB-Wasm streams offline with PyArrow and Arrow native."""

import argparse
from collections import Counter
import errno
import hashlib
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION, reference
from conformance import MOONC_VERSION, checked, classify_read, difference, health_check, invoke
from duckdb_wasm_reference import EXPECTED, FIXTURE, load_payload
from ipc_dictionary_writer_reference import scalar, verify_messages
from ipc_fixed_size_list_writer_reference import IDS, VECTORS
from ipc_map_writer_reference import record_pairs
from ipc_schema import SchemaBuffer
from typed_array_reference import build_probe


DEV124 = FIXTURE / "dev124"


def require_equal(label, expected, actual):
    mismatch = difference(expected, actual)
    if mismatch:
        raise ValueError(f"{label}: {mismatch}")


def pinned(spec):
    data = (DEV124 / spec["file"]).read_bytes()
    if len(data) != spec["bytes"] or hashlib.sha256(data).hexdigest() != spec["sha256"]:
        raise ValueError(f"{spec['file']}: fixture bytes differ from manifest")
    return data


def field(name, kind, *children):
    return {"name": name, "type": kind, "nullable": True, "metadata": [], "children": list(children)}


def model(fields, *batches):
    return {"schema": {"fields": fields, "metadata": []},
            "batches": [{"rows": len(columns[0]), "columns": columns} for columns in batches]}


def sql_models():
    return {
        "ordinary": EXPECTED,
        "list": model([field("label", "string"), field("entries", "list", field("l", "int64"))],
                      [["recent", "empty", "unknown"], [["9007199254740993", None, "-1"], [], None]]),
        "vector": model([field("item_id", "int64"),
                         field("embedding", ["fixed_size_list", 4], field("", "float"))],
                        [list(map(str, IDS)), [
                            [str(struct.unpack("<I", struct.pack("<f", value))[0]) for value in row]
                            for row in VECTORS
                        ]]),
    }


def single_batch(payload):
    if not payload.startswith(b"\xff" * 4) or not payload.endswith(b"\xff" * 4 + bytes(4)):
        raise ValueError("expected modern Stream framing")
    source = pa.BufferReader(payload)
    messages = pa.ipc.MessageReader.open_stream(source)
    schema = next(messages)
    message = next(messages)
    if schema.type != "schema" or message.type != "record batch":
        raise ValueError("expected a schema and a single batch")
    body = source.tell() - message.body.size
    if next(messages, None) is not None or source.tell() != len(payload):
        raise ValueError("unexpected IPC messages or trailing bytes")
    return body, message


def verify_ordinary_layout(body, metadata, batch, payload):
    # Both streams must be uncompressed, with one batch containing three
    # timestamps and one null. Check the absolute offsets used by browser.mjs.
    mask, values = record_pairs(metadata, batch, 2)[-2:]
    if (record_pairs(metadata, batch, 1) != [(3, 0), (3, 1), (3, 1)]
            or (body + mask[0], mask[1]) != (568, 1)
            or (body + values[0], values[1]) != (576, 24)
            or payload[568] & 0b111 != 0b011):
        raise ValueError("ordinary: NULL timestamp buffer layout changed")


def check_capture_layout(name, payload):
    body, message = single_batch(payload)
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    if metadata.ref(record, 3) is not None:
        raise ValueError(f"{name}: unexpected compression")
    if name == "ordinary":
        verify_ordinary_layout(body, metadata, record, payload)


def check_captures(manifest):
    for name, expected in sql_models().items():
        spec = manifest["captures"][name]
        if hashlib.sha256((DEV124 / spec["sql"]).read_bytes()).hexdigest() != spec["sql_sha256"]:
            raise ValueError(f"{name}: SQL differs from manifest")
        payload = pinned(spec)
        baseline = load_payload(fixture=None if name == "ordinary" else name)
        if name == "ordinary":
            check_capture_layout(name, baseline)
            if payload[:592] != baseline[:592] or payload[600:] != baseline[600:]:
                raise ValueError("ordinary: dev124 differs outside the NULL timestamp slot")
        elif payload != baseline:
            raise ValueError(f"{name}: dev124 differs from the dev115 fixture")
        check_capture_layout(name, payload)
        require_equal(name, expected, reference(payload, "stream"))
        yield name, "read", payload, expected


def dictionary_model():
    # Original synthetic input recipe, independent of both encoded streams.
    dictionary = [-(2**63), 2**63 - 1, -(2**53 + 1), 2**53 + 1, *range(4092)]
    batches = []
    for part in range(8):
        if part:
            first = 2**53 + 2 + (part - 1) * 16
            dictionary.extend(range(first, first + 16))
        indices = [0, 1, 2, 3, None, *range(len(dictionary) - 16, len(dictionary)), *range(43)]
        batches.append([[None if index is None else str(dictionary[index]) for index in indices],
                        [str(part)] * len(indices)])
    return model([field("category_id", ["dictionary", "int16", "int64", False]),
                  field("slice_id", "int32")], *batches)


def check_dictionary(name, payload, expected, groups):
    frames = [[(0, 16 if index and name == "delta" else None)] for index in range(8)]
    verify_messages(payload, "stream", [0], 8, dictionaries_before_batches=frames)
    decoded = reference(payload, "stream")
    require_equal(name, expected, decoded)
    actual_groups = []
    for part, batch in enumerate(decoded["batches"]):
        ids, _ = batch["columns"]
        counts = Counter(ids)
        for key in sorted(counts, key=lambda key: (key is None, 0 if key is None else int(key))):
            actual_groups.append({"part": part, "id": key, "items": str(counts[key]), "dtype": "BIGINT"})
    require_equal(f"{name} SQL groups", groups, actual_groups)


def check_compression(name, payload):
    # Codec tags here are Arrow's metadata enums, as opposed to the
    # nanoarrow diagnostic numbers reported by DuckDB-Wasm.
    _, message = single_batch(payload)
    metadata = SchemaBuffer(message.metadata)
    record = metadata.ref(metadata.root(), 2)
    compression = metadata.ref(record, 3)
    if name == "plain":
        if compression is not None:
            raise ValueError("plain: unexpected compression")
        return
    codec, magic = {"lz4": (0, b"\x04\x22\x4d\x18"), "zstd": (1, b"\x28\xb5\x2f\xfd")}[name]
    if (compression is None or scalar(metadata, compression, 0, "<B") != codec
            or scalar(metadata, compression, 1, "<B") != 0):
        raise ValueError(f"{name}: unexpected IPC buffer codec or method")
    compressed = 0
    for offset, size in record_pairs(metadata, record, 2):
        if size == 0:
            continue
        encoded = bytes(message.body.slice(offset, size))
        if struct.unpack_from("<q", encoded)[0] == -1:  # Buffer stored uncompressed.
            continue
        if not encoded[8:].startswith(magic):
            raise ValueError(f"{name}: compressed frame magic differs")
        compressed += 1
    if compressed != 4:
        raise ValueError(f"{name}: expected four compressed buffers, got {compressed}")


def check_imports(manifest):
    groups = json.loads(pinned(manifest["dictionary_rows"]))
    require_equal("dictionary row count", 480, len(groups))
    expected = dictionary_model()
    for name in ("full", "delta"):
        payload = pinned(manifest["imports"][name])
        check_dictionary(name, payload, expected, groups)
        yield name, "read-dictionaries", payload, expected

    ids = [str(9007199254740993 + i) for i in range(256)]
    labels = [None if i % 23 == 0 else "" if i % 19 == 0 else "日本語-" * 64 for i in range(256)]
    expected = model([field("id", "int64"), field("label", "string")], [ids, labels])
    for name, mode in (("plain", "read"), ("lz4", "read-lz4"), ("zstd", "read-zstd")):
        payload = pinned(manifest["imports"][name])
        check_compression(name, payload)
        require_equal(name, expected, reference(payload, "stream"))
        yield name, mode, payload, expected


def invoke_native_case(probe, name, mode, payload):
    try:
        return invoke(probe, mode, "stream", payload)
    except OSError as error:
        if error.errno != errno.E2BIG:
            raise
        raise SystemExit(
            f"{name}: cannot spawn Arrow native probe ({mode}): E2BIG. "
            f"The IPC hex arguments alone use {2 * len(payload):,} bytes. "
            "Check host ARG_MAX (`getconf ARG_MAX`) against the combined "
            "arguments and inherited environment. See conformance/duckdb-wasm/README.md."
        ) from error


def verify_native(cases):
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    with TemporaryDirectory(prefix="arrow-duckdb-dev124-") as work:
        probe = build_probe(Path(work), "native", name="ipc")
        health_check(probe)
        for name, mode, payload, expected in cases:
            result = classify_read("compare", invoke_native_case(probe, name, mode, payload), expected)
            if result["status"] != "PASS":
                raise ValueError(f"{name}: Arrow native read failed: {result}")
            # The dictionary and compression modes already run validate_full.
            if mode == "read":
                validation = invoke_native_case(probe, name, "regression", payload)
                require_equal(f"{name}: Arrow native validate_full", {"kind": "ok"}, validation)
            print(f"{name}: Arrow native schema and batches match and validate_full passed")
        health_check(probe)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pyarrow-only", action="store_true", help="skip building and running Arrow native")
    args = parser.parse_args()
    manifest = json.loads((DEV124 / "manifest.json").read_text(encoding="utf-8"))
    require_equal("format", "stream", manifest["format"])
    require_equal("manifest PyArrow", PYARROW_VERSION, manifest["pyarrow"])
    require_equal("installed PyArrow", PYARROW_VERSION, pa.__version__)
    cases = [*check_captures(manifest), *check_imports(manifest)]
    for name, _, _, _ in cases:
        print(f"{name}: pinned bytes and PyArrow schema and batches match")
    if not args.pyarrow_only:
        verify_native(cases)


if __name__ == "__main__":
    main()
