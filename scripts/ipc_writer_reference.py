#!/usr/bin/env python3
"""Validate independently generated MoonBit IPC against PyArrow, not our Reader."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from ipc_schema import wire_schema
from typed_array_reference import build_probe


def verify_empty(payload):
    with pa.ipc.open_stream(payload) as reader:
        if reader.schema != pa.schema([("column", pa.string())]) or list(reader):
            raise ValueError("unexpected schema-only IPC stream")


def verify_basic(payload):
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
    with pa.ipc.open_stream(payload) as reader:
        if not schema.equals(reader.schema, check_metadata=False):
            raise ValueError(f"unexpected writer schema: {reader.schema}")
        for batch, (start, stop) in zip(reader, slices, strict=True):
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
    if wire_schema(payload, "stream") != expected_metadata:
        raise ValueError("writer changed ordered schema or field metadata")


def verify(target):
    with TemporaryDirectory(prefix="arrow-ipc-writer-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        for name, validator in [("basic", verify_basic), ("empty", verify_empty)]:
            response = invoke(command, "write", name)
            if response["kind"] != "ok":
                raise ValueError(f"{target}: could not build {name} fixture: {response}")
            payload = written_payload(response)
            if not payload.endswith(b"\xff\xff\xff\xff\x00\x00\x00\x00"):
                raise ValueError(f"{target}: invalid or missing IPC end marker")
            validator(payload)
        for name in ("absent-schema-value", "absent-field-value"):
            response = invoke(command, "write", name)
            if response != {"kind": "unsupported", "stage": "write",
                            "reason": "IPC Stream writer requires metadata values"}:
                raise ValueError(f"{target}: missing metadata value was not rejected: {response}")
    print(f"{target}: PyArrow validated IPC writer schema, batches and values")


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
