#!/usr/bin/env python3
"""Compare Core arrays against PyArrow using raw Arrow buffers."""

import argparse
from decimal import Decimal
import json
from pathlib import Path
import shutil
import tempfile

from arrow_reference import PYARROW_VERSION, pa, scalar_value
from conformance import ROOT, TARGETS, checked


def fixtures():
    def sample(kind, dtype, initial, edge, zero, other):
        return kind, pa.array([initial, initial, edge, None, zero, other], type=dtype)

    yield sample("null", pa.null(), None, None, None, None)
    yield sample("bool", pa.bool_(), False, True, False, True)
    yield sample("i8", pa.int8(), 5, -128, 0, 127)
    for kind, dtype, edge, other in (
        ("i16", pa.int16(), -(2**15), 2**15 - 1),
        ("i32", pa.int32(), -(2**31), 2**31 - 1),
        ("u8", pa.uint8(), 2**8 - 1, 42),
        ("u16", pa.uint16(), 2**16 - 1, 42),
        ("u32", pa.uint32(), 2**32 - 1, 42),
    ):
        yield sample(kind, dtype, 5, edge, 0, other)
    yield sample("i64", pa.int64(), 5, -(2**63), 0, 2**63 - 1)
    yield sample("u64", pa.uint64(), 5, 2**64 - 1, 0, 2**53 + 1)
    for kind, dtype in (("f16", pa.float16()), ("f32", pa.float32()), ("f64", pa.float64())):
        yield sample(kind, dtype, 0.5, -0.0, float("nan"), float("inf"))
    for kind, dtype in (("binary", pa.binary()), ("large_binary", pa.large_binary()),
                        ("binary_view", pa.binary_view())):
        yield sample(kind, dtype, b"x", b"0123456789abcde\0", b"", b"\xff")
    yield sample("fixed_binary", pa.binary(3), b"abc", b"\xff\x00d", b"\0\0\0", b"xyz")
    for kind, dtype in (("string", pa.string()), ("large_string", pa.large_string()),
                        ("string_view", pa.string_view())):
        yield sample(kind, dtype, "x", "\ufeff日本語 🚀 Arrow", "", "雪")
    for kind, dtype, edge in (
        ("d32", pa.decimal32(9, 2), "-9999999.99"),
        ("d64", pa.decimal64(18, 3), "-999999999999999.999"),
        ("d128", pa.decimal128(38, 4), "-1234567890123456789012345678901234.5678"),
        ("d256", pa.decimal256(60, 10), "-12345678901234567890123456789012345678901234567890.9876543210"),
    ):
        yield sample(kind, dtype, Decimal(1), Decimal(edge), Decimal(0), Decimal(7))
    for kind, dtype, edge, other in (
        ("date32", pa.date32(), -30000, 30000),
        ("date64", pa.date64(), -86400000, 86400000),
        ("time32", pa.time32("ms"), 86399999, 7),
        ("time64", pa.time64("ns"), 86399999999999, 7),
        ("timestamp", pa.timestamp("ns", "UTC"), -(2**63) + 1, 2**63 - 1),
        ("duration", pa.duration("us"), -(2**63), 2**63 - 1),
    ):
        yield sample(kind, dtype, 0, edge, 0, other)
    yield sample("interval", pa.month_day_nano_interval(), (1, 0, 0),
                 (-3, 5, -9007199254740993), (0, 0, 0), (1, -8, 9007199254740993))
    for kind, dtype in (
        ("list_i8", pa.list_(pa.int8())),
        ("list_view", pa.list_view(pa.int8())),
        ("large_list_view", pa.large_list_view(pa.int8())),
    ):
        yield sample(kind, dtype, [1, 2], [7, None, -128], [], [0, 127])
    yield sample("fixed_list", pa.list_(pa.int8(), 2), [1, 2], [7, None], [None, None], [0, 127])
    yield sample("struct", pa.struct([("s", pa.string()), ("n", pa.int8())]),
                 {"s": "first", "n": 1}, {"s": None, "n": 7},
                 {"s": None, "n": None}, {"s": "last", "n": -128})
    yield sample("map", pa.map_(pa.string(), pa.int8()), [("a", 1)],
                 [("b", None), ("a", 7)], [], [("c", -128)])
    dictionary = pa.array(["unused-prefix", "value", None, "other"]).slice(1)
    indices = pa.array([0, 0, 1, None, 0, 2], type=pa.int8())
    yield "dictionary", pa.DictionaryArray.from_arrays(indices, dictionary)
    yield "ree", pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 4, 5, 6], type=pa.int16()), pa.array(["first", None, "last", None]),
    )

    ids = pa.array([5, 9, 5, 9, 5, 9], type=pa.int8())
    yield "dense", pa.UnionArray.from_dense(
        ids, pa.array([0, 0, 1, 1, 2, 2], type=pa.int32()),
        [pa.array(["a", None, "b"]), pa.array([1, None, 2], type=pa.int8())],
        field_names=["s", "n"], type_codes=[5, 9],
    )
    yield "sparse", pa.UnionArray.from_sparse(
        ids, [pa.array(["a", None, None, None, "b", None]),
              pa.array([None, 1, None, None, None, 2], type=pa.int8())],
        field_names=["s", "n"], type_codes=[5, 9],
    )


NESTED_KINDS = {"list_i8", "fixed_list", "list_view", "large_list_view", "struct",
                "map", "dictionary", "ree", "dense", "sparse"}
ENCODED_KINDS = {"dictionary", "ree", "dense", "sparse"}


def input_column(kind, array, name, start=0):
    # Struct and sparse union field() return sliced children. Extract child
    # views before applying the test's additional parent slice.
    if kind in {"list_i8", "fixed_list", "list_view", "large_list_view"}:
        children = [input_column("i8", array.values, "item")]
    elif kind in {"struct", "map_entries", "dense", "sparse"}:
        children = [input_column("string", array.field(0), array.type.field(0).name),
                    input_column("i8", array.field(1), array.type.field(1).name)]
    elif kind == "map":
        children = [input_column("map_entries", array.values, "entries")]
    elif kind == "ree":
        children = [input_column("i16", array.run_ends, "run_ends"),
                    input_column("string", array.values, "values")]
    else:
        children = []
    dictionary = input_column("string", array.dictionary, "dictionary") if kind == "dictionary" else None
    view = array.slice(start)
    buffers = view.buffers()
    if children:
        buffers = buffers[:view.type.num_buffers]
    return {
        "kind": kind, "name": name, "offset": view.offset, "length": len(view),
        "buffers": [memoryview(buffer).hex() if buffer is not None else None for buffer in buffers],
        "children": children, "dictionary": dictionary,
    }


def canonical(kind, array):
    if kind in ENCODED_KINDS:
        return [None if value.as_py() is None else scalar_value(value.value) for value in array]
    if kind in {"d32", "d64", "d128", "d256"}:
        def unscaled(scalar):
            if not scalar.is_valid:
                return None
            parts = scalar.as_py().as_tuple()
            return ("-" if parts.sign else "") + "".join(map(str, parts.digits))
        return [unscaled(value) for value in array]
    if kind == "interval":
        return [None if not v.is_valid else [v.as_py().months, v.as_py().days,
                                             str(v.as_py().nanoseconds)] for v in array]
    return [scalar_value(value) for value in array]


def build_probe(work, target, name="typed"):
    arrow = work / "arrow"
    arrow.mkdir()
    for path in ("moon.mod", "README.md"):
        shutil.copyfile(ROOT / path, arrow / path)
    shutil.copytree(ROOT / "src", arrow / "src")
    probe = work / "probe"
    shutil.copytree(ROOT / f"conformance/{name}-probe", probe)
    if name != "typed":
        shutil.copyfile(ROOT / "conformance/typed-probe/core_values.mbt", probe / "core_values.mbt")
    (work / "moon.work").write_text('members = ["arrow", "probe"]\n', encoding="utf-8")
    stdout = checked(["moon", "build", ".", "--target", target, "--release", "--output-json"], cwd=probe)
    artifact, = [
        row["path"] for row in map(json.loads, stdout.splitlines())
        if row.get("$message_type") == "artifact"
        and row.get("package") == f"f4ah6o/arrow-{name}-conformance"
        and row.get("target_backend") == target
    ]
    launcher = {"js": ["node"], "wasm": ["moonrun"], "wasm-gc": ["moonrun"]}
    return [*launcher.get(target, []), artifact]


def verify(target):
    fixtures_by_column = list(fixtures())
    names = ["duplicate", "duplicate"] + [kind for kind, _ in fixtures_by_column[2:]]
    batch = pa.RecordBatch.from_arrays([array for _, array in fixtures_by_column], names=names)
    batch.validate(full=True)
    expected = batch.slice(2, 4)
    request = {
        "start": 1, "take": 4,
        "columns": [input_column(kind, array, name, start=1)
                    for (kind, array), name in zip(fixtures_by_column, names, strict=True)],
    }
    with tempfile.TemporaryDirectory(prefix="arrow-typed-") as directory:
        command = build_probe(Path(directory), target)
        result = json.loads(checked([*command, json.dumps(request, separators=(",", ":"))], timeout=30))
    if result["rows"] != expected.num_rows or result["names"] != expected.schema.names:
        raise ValueError(f"{target}: record batch dimensions or field order differ")
    for index, ((kind, _), observed) in enumerate(zip(fixtures_by_column, result["results"], strict=True)):
        array = expected.column(index)
        values = canonical(kind, array)
        if observed["values"] != values:
            raise ValueError(f"{target}/{kind}: Reader values differ")
        physical_source = array.indices if kind == "dictionary" else array
        physical = ([False] * len(array) if kind in {"dense", "sparse", "ree"}
                    else physical_source.is_null().to_pylist())
        logical = [value.as_py() is None if kind in ENCODED_KINDS else not value.is_valid
                   for value in array]
        if observed["physical_nulls"] != physical or observed["logical_nulls"] != logical:
            raise ValueError(f"{target}/{kind}: null masks differ")
        if kind in NESTED_KINDS:
            continue
        buffers = [pa.py_buffer(bytes.fromhex(buffer)) if buffer is not None else None
                   for buffer in observed["built"]]
        rebuilt = pa.Array.from_buffers(array.type, len(array), buffers)
        rebuilt.validate(full=True)
        if canonical(kind, rebuilt) != values:
            raise ValueError(f"{target}/{kind}: Builder buffer values differ")
    built = sum(kind not in NESTED_KINDS for kind, _ in fixtures_by_column)
    print(f"{target}: PyArrow agrees on {len(fixtures_by_column)} Reader and {built} Builder columns", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    options = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    for target in (options.target,) if options.target else TARGETS:
        verify(target)
