#!/usr/bin/env python3
"""Validate independently generated MoonBit IPC against PyArrow, not our Reader."""

import argparse
from decimal import Decimal
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION, legacy_interval_column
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


def verify_fixed(payload, file_format):
    specs = [
        ("half", pa.float16(), "<H", 0x8000, 0x0001),
        ("single", pa.float32(), "<I", 0x80000000, 0x3FC00000),
        ("double", pa.float64(), "<Q", 0x8000000000000000, 0xBFF8000000000000),
        ("decimal32", pa.decimal32(8, 2), None, Decimal("-123456.78"), Decimal("0.01")),
        ("decimal64", pa.decimal64(18, -2), None, Decimal("-999999999999999999E+2"), Decimal("42E+2")),
        ("decimal128", pa.decimal128(38, 3), None, Decimal("-123456789012345678901234567.890"), Decimal("0.999")),
        ("decimal256", pa.decimal256(60, 1), None, Decimal("-12345678901234567890123456789012345678901234567.8"), Decimal("12.3")),
        ("date32", pa.date32(), "ticks", -1, 1),
        ("date64", pa.date64(), "ticks", -86400000, 86400000),
        ("time_s", pa.time32("s"), "ticks", 0, 86399),
        ("time_ms", pa.time32("ms"), "ticks", 1000, 86399999),
        ("time_us", pa.time64("us"), "ticks", 1000000, 86399999999),
        ("time_ns", pa.time64("ns"), "ticks", 1, 86399999999999),
        ("zone", pa.timestamp("ns", tz="Asia/Tokyo"), "ticks", -9007199254740993, 9223372036854775807),
        ("no_zone", pa.timestamp("ms"), "ticks", -1000, 1000),
        ("duration", pa.duration("us"), "ticks", -9007199254740993, 1),
        ("months", "month_interval", "=i", [-18], [820]),
        ("days_millis", "day_time_interval", "=ii", [-3, 5], [8, -25]),
        ("months_days_ns", pa.month_day_nano_interval(), "interval", [-3, 5, -9007199254740993], [8, -2, 1]),
        ("fixed3", pa.binary(3), None, b"\x00\xffa", b"xyz"),
        ("fixed0", pa.binary(0), None, b"", b""),
    ]
    with READERS[file_format](payload) as reader:
        fields = list(reader.schema)
        if len(fields) != len(specs):
            raise ValueError("fixed writer schema field count differs")
        for field, (name, dtype, _, _, _) in zip(fields, specs, strict=True):
            actual_type = str(field.type) if isinstance(dtype, str) else field.type
            if (field.name, actual_type, field.nullable) != (name, dtype, True):
                raise ValueError(f"unexpected fixed writer field: {field}")
        if file_format == "file":
            batches = [reader.get_batch(i) for i in range(reader.num_record_batches)]
        else:
            batches = list(reader)
        if [batch.num_rows for batch in batches] != [3, 0]:
            raise ValueError("fixed writer changed the batch boundaries")
        for batch in batches:
            batch.validate(full=True)
        batch = batches[0]
        for i, (name, dtype, layout, first, last) in enumerate(specs):
            if isinstance(dtype, str):
                # The C++ reader supports old interval types that lack a Python array wrapper.
                values = legacy_interval_column(batch, i, layout)
            else:
                column = batch.column(i)
                if layout and layout.startswith("<"):
                    width = struct.calcsize(layout)
                    buffer = column.buffers()[1]
                    values = [
                        struct.unpack_from(layout, buffer, (column.offset + j) * width)[0]
                        if scalar.is_valid else None for j, scalar in enumerate(column)
                    ]
                elif layout == "ticks":
                    values = [scalar.value if scalar.is_valid else None for scalar in column]
                elif layout == "interval":
                    values = [list(scalar.as_py()) if scalar.is_valid else None for scalar in column]
                else:
                    values = column.to_pylist()
            if values != [first, None, last]:
                raise ValueError(f"fixed writer changed {name}: {values!r}")


def verify(target):
    with TemporaryDirectory(prefix="arrow-ipc-writer-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        for file_format, prefix in [("stream", ""), ("file", "file-")]:
            for name, validator in [("basic", verify_basic), ("empty", verify_empty), ("fixed", verify_fixed)]:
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
