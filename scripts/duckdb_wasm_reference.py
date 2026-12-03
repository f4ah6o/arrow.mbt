#!/usr/bin/env python3
"""Gate a pinned DuckDB-Wasm query's original Arrow IPC Stream bytes."""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from arrow_reference import PYARROW_VERSION, reference
from conformance import MOONC_VERSION, ROOT, TARGETS, checked, classify_read, difference, health_check, invoke
from typed_array_reference import build_probe


FIXTURE = ROOT / "conformance" / "duckdb-wasm"
CONTINUATION = b"\xff" * 4
EOS = CONTINUATION + b"\x00" * 4

# Derive this expectation from query.sql, not from the captured bytes.
EXPECTED = {
    "schema": {
        "fields": [
            {"name": name, "type": dtype, "nullable": True, "metadata": [], "children": []}
            for name, dtype in (
                ("id", "int64"), ("label", "string"), ("observed_at", ["timestamp", "us", None]),
            )
        ],
        "metadata": [],
    },
    "batches": [{
        "rows": 3,
        "columns": [
            ["9007199254740993", "-1", "2"],
            ["日本語", "", None],
            # Raw signed microseconds: include a sub-millisecond instant before the epoch.
            ["1767323045123456", "-1", None],
        ],
    }],
}


def load_payload(*, fixture=None):
    provenance = json.loads((FIXTURE / "provenance.json").read_text(encoding="utf-8"))
    if fixture is not None:
        provenance.update(json.loads((FIXTURE / f"{fixture}-provenance.json").read_text(encoding="utf-8")))
    sql = (FIXTURE / f"{fixture or 'query'}.sql").read_bytes()
    payload = (FIXTURE / f"{fixture or 'ordered-query'}.arrows").read_bytes()
    if hashlib.sha256(sql).hexdigest() != provenance["sql_sha256"]:
        raise ValueError("DuckDB-Wasm fixture SQL differs from the captured query")
    if (len(payload) != provenance["payload_bytes"]
            or hashlib.sha256(payload).hexdigest() != provenance["payload_sha256"]):
        raise ValueError("DuckDB-Wasm captured IPC bytes do not match their provenance")
    if (provenance["format"] != "stream"
            or not payload.startswith(CONTINUATION) or not payload.endswith(EOS)):
        raise ValueError("expected the captured Arrow IPC Stream, not an Arrow IPC File")
    if fixture == "struct" and (
        provenance["zeroed_null_value_bytes"] != [680, 696]
        or payload[656] & 7 != 0b011
        or payload[664] & 7 != 0b001
        or payload[680:696] != bytes(16)
    ):
        raise ValueError("Struct fixture null backing canonicalization differs")
    return payload


def verify(target, payload):
    with TemporaryDirectory(prefix="arrow-duckdb-wasm-") as work:
        command = build_probe(Path(work), target, name="ipc")
        health_check(command)
        result = classify_read("compare", invoke(command, "read", "stream", payload), EXPECTED)
        if result["status"] != "PASS":
            raise ValueError(f"{target}: DuckDB-Wasm IPC Stream read failed: {result}")
        health_check(command)
    print(f"{target}: DuckDB-Wasm IPC Stream matches SQL and PyArrow (one batch, three rows)", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    if pa.__version__ != PYARROW_VERSION:
        raise SystemExit(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise SystemExit(f"expected MoonBit compiler {MOONC_VERSION}")
    payload = load_payload()
    # No fallback to File, no re-encoding, and no corpus-specific validation waiver.
    changed = difference(EXPECTED, reference(payload, "stream"))
    if changed:
        raise ValueError(f"PyArrow differs from the DuckDB-Wasm query contract: {changed}")
    for target in ((args.target,) if args.target else TARGETS):
        verify(target, payload)


if __name__ == "__main__":
    main()
