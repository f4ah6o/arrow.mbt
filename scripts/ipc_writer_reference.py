#!/usr/bin/env python3
"""Validate independently generated MoonBit IPC against PyArrow, not our Reader."""

import argparse
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from ipc_schema import schema_tables, wire_schema
from typed_array_reference import build_probe


READERS = {"stream": pa.ipc.open_stream, "file": pa.ipc.open_file}
EOS = b"\xff\xff\xff\xff\x00\x00\x00\x00"


def verify_empty(payload, file_format):
    with READERS[file_format](payload) as reader:
        count = reader.num_record_batches if file_format == "file" else len(list(reader))
        if reader.schema != pa.schema([("column", pa.string())]) or count:
            raise ValueError(f"unexpected schema-only IPC {file_format}")


def verify_basic(payload, file_format):
    fields = [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("id", pa.uint64()),
        pa.field("flag", pa.bool_()),
        pa.field("label", pa.string()),
        pa.field("large_label", pa.large_string()),
        pa.field("raw", pa.binary()),
        pa.field("large_raw", pa.large_binary()),
        pa.field("nulls", pa.null()),
    ]
    values = [
        [-7, -(1 << 63), -3, -2, 0, 1, 2, 3, (1 << 63) - 1, 42],
        [0, (1 << 64) - 1, None, 3, 4, 5, 6, 7, None, 9],
        [False, True, False, None, True, True, False, True, False, True],
        ["dropped", "日本語", "", None, "df", "emoji 🧪", "x", "a\x00b", None, "later"],
        ["before", None, "一", "", "rz", "e", "f", None, "終", "after"],
        [b"drop", b"\x11", None, b"\x00", b"ab", b"", None, b"\xf0", b"z", b"end"],
        [b"drop", b"\xff\x00", None, b"", b"cd", None, b"\x00", None, b"a", b"end"],
        [None] * 10,
    ]
    schema = pa.schema(fields)
    slices = [(1, 9), (5, 5), (9, 10)]
    with READERS[file_format](payload) as reader:
        if not schema.equals(reader.schema, check_metadata=False):
            raise ValueError(f"unexpected writer schema: {reader.schema}")
        if file_format == "file":
            if reader.num_record_batches != len(slices):
                raise ValueError("file footer changed the batch count")
            # Seek in reverse order, including a zero-row batch in the middle.
            batches = (reader.get_batch(i) for i in reversed(range(len(slices))))
            slices = list(reversed(slices))
        else:
            batches = reader
        for batch, (start, stop) in zip(batches, slices, strict=True):
            batch.validate(full=True)
            if batch.num_rows != stop - start:
                raise ValueError("writer changed the batch row count")
            for index, column in enumerate(batch.columns):
                if column.to_pylist() != values[index][start:stop]:
                    raise ValueError(f"writer changed column {index} rows {start}:{stop}")
    expected_metadata = {
        "metadata": [["6b", b"first".hex()], ["6b", ""], ["", b"empty key".hex()]],
        "fields": [
            {"name": field.name,
             "metadata": [["756e6974", "74657874"], ["656d707479", ""]] if i == 3 else [],
             "children": []}
            for i, field in enumerate(fields)
        ],
    }
    if wire_schema(payload, file_format) != expected_metadata:
        raise ValueError("writer changed ordered schema or field metadata")
    if file_format == "file":
        (footer, _), _ = schema_tables(payload, "file")
        if footer.metadata(footer.root(), 4) != [
            [b"comment".hex(), b"example".hex()], [b"comment".hex(), ""],
        ]:
            raise ValueError("writer changed separate file footer metadata")


def verify_framing(payload, file_format):
    eos_end = len(payload)
    if file_format == "file":
        if not payload.startswith(b"ARROW1\0\0") or not payload.endswith(b"ARROW1"):
            raise ValueError("invalid IPC file magic or padding")
        footer_size, = struct.unpack_from("<i", payload, len(payload) - 10)
        eos_end = len(payload) - 10 - footer_size
    if payload[eos_end - len(EOS):eos_end] != EOS:
        raise ValueError("invalid or missing IPC end marker")


def verify(target):
    with TemporaryDirectory(prefix="arrow-ipc-writer-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        for file_format, prefix in [("stream", ""), ("file", "file-")]:
            for name, validator in [("basic", verify_basic), ("empty", verify_empty)]:
                response = invoke(command, "write", prefix + name)
                if response["kind"] != "ok":
                    raise ValueError(f"{target}: could not build {prefix}{name} fixture: {response}")
                payload = written_payload(response)
                verify_framing(payload, file_format)
                validator(payload, file_format)
        for name in (
            "absent-schema-value", "absent-field-value",
            "file-absent-schema-value", "file-absent-field-value", "file-absent-footer-value",
        ):
            response = invoke(command, "write", name)
            if response != {"kind": "unsupported", "stage": "write",
                            "reason": "IPC writer requires metadata values"}:
                raise ValueError(f"{target}: missing metadata value was not rejected: {response}")
    print(f"{target}: PyArrow validated Stream and File writer schema, batches and values")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise ValueError(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise ValueError(f"expected MoonBit compiler {MOONC_VERSION}")
    for target in (args.target,) if args.target else TARGETS:
        verify(target)
