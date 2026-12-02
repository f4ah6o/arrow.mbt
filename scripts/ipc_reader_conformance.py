#!/usr/bin/env python3
"""Measure the product IPC Reader against the pinned Arrow corpus."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import types as at

from arrow_reference import (
    PYARROW_VERSION, ipc_bytes, missing_metadata_smoke, reference, scalar_value, type_descriptor,
)
from conformance import (
    DATA, MOONC_VERSION, ROOT, TARGETS, UPSTREAMS, checked, classify_read, fetch, health_check,
    invoke, json_report, load_cases, load_inputs,
)
from typed_array_reference import build_probe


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


def value_model(value):
    if at.is_union(value.type):
        return value_model(value.value) if value.value is not None else None
    if not value.is_valid:
        return None
    if isinstance(value, (pa.DictionaryScalar, pa.RunEndEncodedScalar, pa.ExtensionScalar)):
        return value_model(value.value)
    if isinstance(value, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar,
                          pa.ListViewScalar, pa.LargeListViewScalar, pa.MapScalar)):
        return [value_model(child) for child in value.values]
    if at.is_struct(value.type):
        return [value_model(value[i]) for i in range(value.type.num_fields)]
    if at.is_decimal(value.type):
        signed, digits, _ = value.as_py().as_tuple()
        return ("-" if signed else "") + "".join(map(str, digits))
    if str(value.type) == "month_day_nano_interval":
        parts = value.as_py()
        return [parts.months, parts.days, str(parts.nanoseconds)]
    return scalar_value(value)


def smoke_product(command):
    entries = pa.KeyValueMetadata([(b"k", b"a"), (b"k", b""), (b"", b"empty")])
    schema = pa.schema([pa.field("value", pa.int64(), metadata=entries)], metadata=entries)
    batches = [pa.RecordBatch.from_arrays([pa.array(values, type=pa.int64())], schema=schema)
               for values in ([-(2**63), None], [2**63 - 1])]
    for file_format in ("file", "stream"):
        payload = ipc_bytes(schema, batches, file_format)
        expected = reference(payload, file_format, scalar_reader=value_model, field_reader=field_model)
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
    expected = reference(payload, "stream", scalar_reader=value_model, field_reader=field_model)
    measured = classify_read("compare", invoke(command, "read", "stream", payload), expected)
    if measured["status"] != "PASS":
        raise ValueError(f"dictionary replacement smoke test failed: {measured}")

    smoke_dictionary_before_definition(command)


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
        expected = reference(payload, "stream", scalar_reader=value_model, field_reader=field_model)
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


def measure(target, inputs):
    with TemporaryDirectory(prefix="arrow-ipc-reader-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        smoke_product(command)
        results = []
        for case, payload, expected in inputs:
            expectation = case["expectation"]
            mode = "read" if expectation == "compare" else "regression"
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
                                     scalar_reader=value_model, field_reader=field_model)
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
