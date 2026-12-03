#!/usr/bin/env python3
"""Gate product Reader → Writer round-trips of ten pinned Arrow IPC inputs."""

import argparse
from collections import Counter
import hashlib
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import types as at

from arrow_reference import PYARROW_VERSION, reference
from conformance import (
    DATA, MOONC_VERSION, ROOT, TARGETS, UPSTREAMS, checked, classify_read, difference, fetch,
    health_check, invoke, json_report, load_cases, load_inputs, written_payload,
)
from ipc_reader_conformance import column_model, field_model
from ipc_schema import schema_tables
from ipc_writer_reference import verify_framing
from typed_array_reference import build_probe


FIXTURES = {
    "generated_primitive": None,
    "generated_primitive_no_batches": None,
    "generated_primitive_zerolength": None,
    "generated_datetime": "Date64 value must represent a whole day",
    "generated_decimal": "decimal value exceeds the declared precision",
}
DIRECTORY = "data/arrow-ipc-stream/integration/1.0.0-littleendian"
CASES = {
    f"{DIRECTORY}/{name}.{extension}": reason
    for name, reason in FIXTURES.items()
    for extension in ("arrow_file", "stream")
}


def roundtrip_column(column):
    # Compare the actual selected float bits, not PyArrow's Python float
    # projection, which may quiet signaling NaNs or normalize their payloads.
    if not at.is_floating(column.type):
        return column_model(column)
    fmt = {16: "<H", 32: "<I", 64: "<Q"}[column.type.bit_width]
    width = struct.calcsize(fmt)
    buffer = column.buffers()[1]
    return [
        str(struct.unpack_from(fmt, buffer, (column.offset + i) * width)[0])
        if value.is_valid else None
        for i, value in enumerate(column)
    ]


def full_reference(payload, file_format):
    data = reference(payload, file_format, column_reader=roundtrip_column, field_reader=field_model)
    if file_format == "file":
        (footer, _), _ = schema_tables(payload, "file")
        # This is separate from schema and field metadata.
        data["footer_metadata"] = footer.metadata(footer.root(), 4)
    return data


def assess_writer(case, response, expected):
    rejection = CASES[case["id"]]
    kind = response["kind"]
    stage = response.get("stage")
    reason = response.get("reason")
    if kind != "ok":
        status = ("EXPECTED_INVALID" if rejection is not None and (kind, stage, reason)
                  == ("invalid", "roundtrip", rejection) else "FAIL")
        return {"status": status, "kind": kind, "stage": stage, "reason": reason}
    if rejection is not None:
        return {"status": "FAIL", "reason": f"accepted input requiring writer rejection: {rejection}"}
    try:
        payload = written_payload(response)
        verify_framing(payload, case["format"])
        readback = full_reference(payload, case["format"])
        changed = difference(expected, readback)
    except (RuntimeError, ValueError, OSError, struct.error, pa.ArrowException) as error:
        return {"status": "FAIL", "reason": f"independent output validation: {error}"}
    if changed:
        return {"status": "FAIL", "reason": changed}
    return {"status": "PASS", "output_bytes": len(payload)}


def prepare_inputs(corpus):
    inputs = []
    for case, payload in load_inputs(corpus, load_cases()):
        if case["id"] not in CASES:
            continue
        legacy = case["legacy_columns"]
        rejection = CASES[case["id"]]
        if case["expectation"] != "compare" or bool(legacy) != (rejection is not None):
            raise ValueError(f"unexpected fixture classification: {case['id']}")
        # No legacy waiver is used on any successful writer path. The
        # existing per-column Reader exceptions only validate the old inputs.
        projection = reference(payload, case["format"], legacy,
                               column_reader=column_model, field_reader=field_model)
        expected = full_reference(payload, case["format"]) if rejection is None else None
        inputs.append((case, payload, projection, expected))
    if {case["id"] for case, *_ in inputs} != CASES.keys():
        raise ValueError("not all Writer round-trip fixtures are present")
    return inputs


def measure(target, inputs):
    with TemporaryDirectory(prefix="arrow-ipc-roundtrip-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        rows = []
        for case, payload, projection, expected in inputs:
            file_format = case["format"]
            reader = classify_read("compare", invoke(command, "read", file_format, payload), projection)
            writer = assess_writer(case, invoke(command, "roundtrip", file_format, payload), expected)
            rows.append({
                "id": case["id"], "format": file_format, "sha256": case["sha256"],
                "batch_rows": [batch["rows"] for batch in projection["batches"]],
                "reader": reader, "writer": writer,
            })
        health_check(command)
    return {
        "target": target, "compiler": MOONC_VERSION, "pyarrow": PYARROW_VERSION,
        "corpus_revision": UPSTREAMS["arrow-testing"][1],
        "manifest_sha256": hashlib.sha256((DATA / "manifest.tsv").read_bytes()).hexdigest(),
        "summary": {
            "reader": dict(sorted(Counter(row["reader"]["status"] for row in rows).items())),
            "writer": dict(sorted(Counter(row["writer"]["status"] for row in rows).items())),
        },
        "cases": rows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--cache", type=Path, default=ROOT / ".conformance")
    parser.add_argument("--output", type=Path, default=ROOT / ".conformance" / "ipc-writer-roundtrip")
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    args.cache.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    inputs = prepare_inputs(fetch(args.cache.resolve(), "arrow-testing"))
    failed = False
    for target in ((args.target,) if args.target else TARGETS):
        artifact = measure(target, inputs)
        (args.output / f"{target}.json").write_text(json_report(artifact), encoding="utf-8")
        print(f"{target}: {artifact['summary']}", flush=True)
        for row in artifact["cases"]:
            if row["reader"]["status"] != "PASS" or row["writer"]["status"] == "FAIL":
                failed = True
                print(f"{row['id']}: Reader {row['reader']}; Writer {row['writer']}", flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
