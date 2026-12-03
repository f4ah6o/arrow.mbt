#!/usr/bin/env python3
"""Build the MoonArrow IPC probe and measure the pinned Apache Arrow corpus."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from arrow_reference import (
    LEGACY_ERRORS, PYARROW_VERSION, missing_metadata_smoke, pa, reference, smoke_inputs,
)
from ipc_schema import wire_schema

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "conformance"
UPSTREAMS = {
    "arrow-testing": ("apache", "5a26d35785ff8761e56d79eebff971f6f737e18c"),
    "MoonArrow": ("buildliming", "8def3b84b78558d9a29ea46f318819f95252fac4"),
}
MOONC_VERSION = "1.0.0-rc1+3c0520448"
TARGETS = ("native", "js", "wasm", "wasm-gc")
STATES = ("PASS", "FAIL", "UNSUPPORTED", "SKIP")
ARROW_ERRORS = ("invalid", "unsupported", "limit")
REGRESSION_OUTCOMES = {
    "ok": "Decoded",
    "invalid": "Invalid",
    "unsupported": "Unsupported",
    "limit": "LimitExceeded",
}
COUNTS = Counter({("compare", "file"): 91, ("compare", "stream"): 91,
                  ("regression", "file"): 57, ("regression", "stream"): 80,
                  ("reject-version", "stream"): 1})
TIMEOUT = 10
HEX_CHUNK_BYTES = 16384


def checked(args, cwd=None, timeout=180):
    result = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{' '.join(map(str, args))} exited {result.returncode}\n"
                           f"{result.stdout}{result.stderr}")
    return result.stdout


def fetch(cache, name):
    owner, revision = UPSTREAMS[name]
    checkout = cache / name
    if not checkout.exists():
        with tempfile.TemporaryDirectory(dir=cache) as temp:
            clone = Path(temp) / name
            clone.mkdir()
            checked(["git", "init", "-q"], cwd=clone)
            checked(["git", "fetch", "--quiet", "--depth=1",
                     f"https://github.com/{owner}/{name}.git", revision], cwd=clone)
            checked(["git", "checkout", "--quiet", "--detach", revision], cwd=clone)
            clone.rename(checkout)
    head = checked(["git", "rev-parse", "HEAD"], cwd=checkout).strip()
    status = checked(["git", "status", "--porcelain", "--untracked-files=all"], cwd=checkout)
    if head != revision or status:
        raise RuntimeError(f"{checkout} must be a clean checkout of {revision}")
    return checkout


def inventory(corpus):
    discovered = {}
    for path in (corpus / "data/arrow-ipc-stream/integration").rglob("*"):
        if path.suffix in (".arrow_file", ".stream"):
            discovered[path.relative_to(corpus).as_posix()] = (
                "compare", "file" if path.suffix == ".arrow_file" else "stream"
            )
    for file_format in ("file", "stream"):
        for path in (corpus / f"data/arrow-ipc-{file_format}").iterdir():
            if path.is_file() and path.name != "README.md":
                discovered[path.relative_to(corpus).as_posix()] = ("regression", file_format)
    future = "data/forward-compatibility/schema_v6.arrow"
    if not (corpus / future).is_file():
        raise RuntimeError(f"missing corpus fixture {future}")
    discovered[future] = ("reject-version", "stream")
    return discovered


def load_cases():
    with (DATA / "manifest.tsv").open(newline="", encoding="utf-8") as source:
        cases = list(csv.DictReader(source, delimiter="\t"))
    ids = [case["id"] for case in cases]
    if ids != sorted(set(ids)):
        raise RuntimeError("manifest IDs must be unique and sorted")
    if Counter((case["expectation"], case["format"]) for case in cases) != COUNTS:
        raise RuntimeError("unexpected manifest counts")
    exceptions = Counter()
    for case in cases:
        columns = {}
        if case["legacy_columns"]:
            if case["expectation"] != "compare":
                raise RuntimeError("legacy validation applies only to normal Reader inputs")
            for entry in case["legacy_columns"].split(","):
                column, rule = entry.split(":")
                index = int(column)
                if index < 0 or index in columns or rule not in LEGACY_ERRORS:
                    raise RuntimeError(f"invalid legacy rule for {case['id']}: {entry}")
                columns[index] = rule
            exceptions.update(set(columns.values()))
        case["legacy_columns"] = columns
    if exceptions != {"date64-not-whole-days": 6, "time-end-of-day": 4,
                      "decimal-outside-precision": 10}:
        raise RuntimeError("unexpected legacy validation exceptions")
    return cases


def load_inputs(corpus, cases):
    registered = {case["id"]: (case["expectation"], case["format"]) for case in cases}
    if inventory(corpus) != registered:
        raise RuntimeError("corpus inventory differs from the manifest")
    for case in cases:
        payload = (corpus / case["id"]).read_bytes()
        if hashlib.sha256(payload).hexdigest() != case["sha256"]:
            raise RuntimeError(f"fixture digest mismatch: {case['id']}")
        yield case, payload


def build(cache, target):
    probe = cache / "probe"
    probe.mkdir(exist_ok=True)
    for source in (DATA / "probe").iterdir():
        if source.is_file():
            destination = probe / source.name
            if not destination.exists() or source.read_bytes() != destination.read_bytes():
                shutil.copyfile(source, destination)
    workspace = cache / "moon.work"
    content = 'members = ["probe", "MoonArrow"]\n'
    if not workspace.exists() or workspace.read_text() != content:
        workspace.write_text(content)
    stdout = checked(["moon", "build", ".", "--target", target, "--release", "--output-json"], cwd=probe)
    artifacts = [
        item["path"] for item in map(json.loads, stdout.splitlines())
        if item.get("$message_type") == "artifact" and item.get("package") == "f4ah6o/arrow-conformance"
        and item.get("target_backend") == target
    ]
    if len(artifacts) != 1 or not Path(artifacts[0]).is_file():
        raise RuntimeError(f"missing executable for {target}")
    launcher = {"js": ["node"], "wasm": ["moonrun"], "wasm-gc": ["moonrun"]}
    return [*launcher.get(target, []), artifacts[0]]


def invoke(command, mode, file_format=None, payload=b"", timeout=TIMEOUT):
    args = [*command, mode]
    if file_format is not None:
        args.append(file_format)
        args.extend(payload[i:i + HEX_CHUNK_BYTES].hex()
                    for i in range(0, len(payload), HEX_CHUNK_BYTES))
    try:
        process = subprocess.run(args, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"kind": "process-error", "reason": "probe timed out"}
    if process.returncode:
        # A trap may be an exit code or a signal depending on the runtime.
        return {"kind": "process-error", "reason": f"probe crashed (exit {process.returncode})"}
    try:
        result = json.loads(process.stdout)
    except (ValueError, UnicodeError) as error:
        raise RuntimeError(f"invalid probe JSON in {mode}") from error
    if not isinstance(result, dict):
        raise RuntimeError(f"invalid probe response in {mode}")
    if result.get("kind") == "ok":
        keys = {"read": {"data"}, "read-lz4": {"data"}, "read-zstd": {"data"},
                "read-dictionaries": {"data", "dictionaries"}, "write": {"hex"}, "roundtrip": {"hex"},
                "health": {"protocol"}, "regression": set()}[mode]
        if result.keys() != keys | {"kind"}:
            raise RuntimeError(f"invalid success response in {mode}")
    elif (result.get("kind") not in ARROW_ERRORS
          or result.get("stage") not in ("decode", mode)
          or not isinstance(result.get("reason"), str)):
        raise RuntimeError(f"invalid error response in {mode}")
    return result


def health_check(command):
    if invoke(command, "health") != {"kind": "ok", "protocol": 1}:
        raise RuntimeError(f"probe health check failed: {command}")


def result(status, reason):
    return {"status": status, "reason": reason}


def difference(expected, actual, path="$"):
    if type(expected) is not type(actual):
        return f"{path}: expected {type(expected).__name__}, got {type(actual).__name__}"
    if isinstance(expected, dict):
        if expected.keys() != actual.keys():
            return f"{path}: object keys differ"
        entries = ((key, expected[key], actual[key]) for key in expected)
    elif isinstance(expected, list):
        if len(expected) != len(actual):
            return f"{path}: expected {len(expected)} entries, got {len(actual)}"
        entries = ((f"[{index}]", left, right)
                   for index, (left, right) in enumerate(zip(expected, actual, strict=True)))
    elif expected != actual:
        return f"{path}: expected {expected!r}, got {actual!r}"
    else:
        return None
    for key, left, right in entries:
        change = difference(left, right, f"{path}{key}" if key.startswith("[") else f"{path}.{key}")
        if change is not None:
            return change
    return None


def compare(expected, actual):
    change = difference(expected, actual)
    return result("FAIL", change) if change else result("PASS", "schema and batch values match")


def classify_read(expectation, response, expected=None):
    kind = response["kind"]
    reason = response.get("reason", "")
    stage = response.get("stage")
    if expectation == "compare":
        if kind == "ok":
            return compare(expected, response["data"])
        if kind == "unsupported":
            return result("UNSUPPORTED", f"{stage}: {reason}")
    elif expectation == "regression":
        if kind == "ok":
            return {**result("PASS", "decoded and validated all batches"), "outcome": "Decoded"}
        if kind in ARROW_ERRORS and stage == "decode":
            return {**result("PASS", f"decode {kind}: {reason}"), "outcome": REGRESSION_OUTCOMES[kind]}
    elif expectation == "reject-version":
        if (kind == "unsupported" and stage == "decode"
                and reason in ("IPC metadata version", "footer metadata version")):
            return result("PASS", f"decode unsupported: {reason}")
        if kind == "ok":
            return result("FAIL", "accepted future metadata version")
    return result("FAIL", f"{stage} {kind}: {reason}" if stage else reason)


def written_payload(response):
    if not isinstance(response["hex"], str):
        raise RuntimeError("invalid write response payload")
    try:
        return bytes.fromhex(response["hex"])
    except ValueError as error:
        raise RuntimeError("invalid write response hex") from error


def assess_write(response, expected, case):
    kind = response["kind"]
    if kind != "ok":
        stage = response.get("stage")
        status = "UNSUPPORTED" if kind == "unsupported" and stage == "write" else "FAIL"
        reason = response["reason"]
        return result(status, f"{stage} {kind}: {reason}" if stage else reason)
    payload = written_payload(response)
    try:
        readback = reference(payload, case["format"])
    except (pa.ArrowException, OSError, ValueError, OverflowError) as error:
        return result("FAIL", f"IPC readback: {error}")
    return compare(expected, readback)


def check_missing_metadata(command):
    for file_format in ("file", "stream"):
        payload, expected = missing_metadata_smoke(file_format)
        response = invoke(command, "read", file_format, payload)
        read = classify_read("compare", response, expected)
        if read["status"] != "PASS":
            raise RuntimeError(f"{file_format} Reader missing-value metadata: {read}")
        response = invoke(command, "write", file_format, payload)
        if response["kind"] != "ok":
            raise RuntimeError(f"{file_format} Writer missing-value metadata: {response}")
        output = written_payload(response)
        change = difference(wire_schema(payload, file_format), wire_schema(output, file_format))
        if change:
            raise RuntimeError(f"{file_format} Writer missing-value metadata: {change}")


def run_case(command, case, payload, expected):
    expectation = case["expectation"]
    mode = "read" if expectation == "compare" else "regression"
    response = invoke(command, mode, case["format"], payload)
    measured = {"id": case["id"], "read": classify_read(expectation, response, expected)}
    if expectation == "compare":
        if measured["read"]["status"] == "PASS":
            write = invoke(command, "write", case["format"], payload)
            measured["write"] = assess_write(write, expected, case)
        else:
            measured["write"] = result("SKIP", f"read {measured['read']['status']}")
    return measured


def inputs_and_references(cache, cases):
    inputs = []
    for case, payload in load_inputs(fetch(cache, "arrow-testing"), cases):
        expected = None
        if case["expectation"] == "compare":
            try:
                expected = reference(payload, case["format"], case["legacy_columns"])
            except Exception as error:
                raise RuntimeError(f"cannot validate reference for {case['id']}: {error}") from error
        inputs.append((case, payload, expected))
    return inputs


def target_result(target, measured):
    return {"target": target, "compiler": MOONC_VERSION, "pyarrow": PYARROW_VERSION,
            "revisions": {name: rev for name, (_, rev) in UPSTREAMS.items()},
            "manifest_sha256": hashlib.sha256((DATA / "manifest.tsv").read_bytes()).hexdigest(),
            "cases": measured}


def validate_target(target, artifact, cases):
    measured = artifact["cases"]
    if artifact != target_result(target, measured):
        raise RuntimeError(f"{target}: run metadata differs")
    if [row["id"] for row in measured] != [case["id"] for case in cases]:
        raise RuntimeError(f"{target}: missing, extra or out-of-order cases")
    for row, case in zip(measured, cases, strict=True):
        has_write = case["expectation"] == "compare"
        if row.keys() != ({"id", "read", "write"} if has_write else {"id", "read"}):
            raise RuntimeError(f"{target}: missing or extra results for {case['id']}")
        for stage in ("read", "write") if has_write else ("read",):
            record = row[stage]
            expected_keys = {"status", "reason"}
            if case["expectation"] == "regression" and record["status"] == "PASS":
                expected_keys.add("outcome")
                if record.get("outcome") not in REGRESSION_OUTCOMES.values():
                    raise RuntimeError(f"{target}: invalid regression outcome for {case['id']}")
            if (record.keys() != expected_keys or record["status"] not in STATES
                    or not isinstance(record["reason"], str) or not record["reason"]):
                raise RuntimeError(f"{target}: invalid {stage} result for {case['id']}")
        if row["read"]["status"] == "SKIP":
            raise RuntimeError(f"{target}: skipped reading {case['id']}")
        if has_write and (row["write"]["status"] == "SKIP") != (row["read"]["status"] != "PASS"):
            raise RuntimeError(f"{target}: invalid write eligibility for {case['id']}")


def json_report(artifact):
    # Keep each case on one line for focused baseline diffs.
    metadata = {key: value for key, value in artifact.items() if key != "cases"}
    header = json.dumps(metadata, indent=2, ensure_ascii=True)
    entries = ",\n".join("    " + json.dumps(row, ensure_ascii=True) for row in artifact["cases"])
    return header[:-2] + ',\n  "cases": [\n' + entries + "\n  ]\n}\n"


def markdown(artifacts, cases):
    expectations = {case["id"]: case["expectation"] for case in cases}
    lines = [
        "# MoonArrow IPC 互換性ベースライン",
        "",
        "このレポートは `scripts/conformance.py` が生成する。",
        "",
        f"- MoonBit コンパイラ `{MOONC_VERSION}`",
        f"- PyArrow `{PYARROW_VERSION}`",
        *[f"- {name} `{rev}`" for name, (_, rev) in UPSTREAMS.items()],
    ]
    sections = (
        ("正常系 Reader 互換性", "compare", "read", 182, STATES,
         "公式 IPC のスキーマと値を照合する。互換率の分母は正常系 182 件。"),
        ("正常系 Writer 書き戻し互換性", "compare", "write", 182, STATES,
         "読み取りが PASS の場合に同じ形式で書き戻し、PyArrow の厳密検証と値比較を行う。"
         "互換率の分母は SKIP を含む正常系 182 件。"),
        ("クラッシュ回帰と安全性", "regression", "read", 137,
         (*REGRESSION_OUTCOMES.values(), "FAIL"),
         "Decoded はデコードと全バッチの検証を完了した件数。"
         "Unsupported による拒否では、後段のデコード処理の安全性は未検証。"
         "FAIL はクラッシュ、時間超過、またはデコード後の検証エラーを含む。"),
        ("将来バージョンの拒否", "reject-version", "read", 1, ("PASS", "FAIL"),
         "将来のメタデータバージョンを型付きエラーで拒否した場合に PASS とする。"),
    )
    for title, expectation, stage, total, states, explanation in sections:
        rate = expectation == "compare"
        headers = ["Target", "Total", *states]
        if rate:
            headers.append("互換率")
        lines.extend([
            "", f"## {title}", "", explanation, "",
            "| " + " | ".join(headers) + " |",
            "| --- | " + " | ".join(["---:"] * (len(headers) - 1)) + " |",
        ])
        for target, artifact in artifacts.items():
            counts = Counter(
                row[stage].get("outcome", row[stage]["status"])
                for row in artifact["cases"] if expectations[row["id"]] == expectation
            )
            if counts.total() != total or counts.keys() - set(states):
                raise RuntimeError(f"{target}: invalid result counts for {expectation} {stage}")
            cells = [target, total, *(counts[state] for state in states)]
            if rate:
                cells.append(f"{counts['PASS'] / total:.1%}")
            lines.append("| " + " | ".join(map(str, cells)) + " |")
    lines.extend([
        "", "ケース別の判定と理由は固定ベースラインに収録する。", "",
        *[f"- [{target}](conformance/baseline/{target}.json)" for target in artifacts],
        "", "[入力のマニフェスト](conformance/manifest.tsv) には SHA-256 と旧フィクスチャ 16 件の列別検証例外を記録する。",
    ])
    return "\n".join(lines) + "\n"


def verify_baseline(target, artifact):
    path = DATA / "baseline" / f"{target}.json"
    baseline = json.loads(path.read_text(encoding="utf-8"))
    if baseline == artifact:
        return
    old_cases = {row["id"]: row for row in baseline["cases"]}
    changes = [
        row["id"] for row in artifact["cases"]
        if row != old_cases.get(row["id"])
    ]
    detail = ", ".join(changes[:5])
    raise RuntimeError(f"{target}: baseline differs ({len(changes)} changed cases)"
                       + (f": {detail}" if detail else ""))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--target", choices=TARGETS, help="measure a single target")
    mode.add_argument("--collect", action="store_true", help="assemble existing target reports in --output")
    parser.add_argument("--cache", type=Path, default=ROOT / ".conformance")
    parser.add_argument("--output", type=Path, default=ROOT / ".conformance" / "results")
    parser.add_argument("--check", action="store_true", help="require equality with the committed baseline")
    options = parser.parse_args()
    cases = load_cases()
    options.output.mkdir(parents=True, exist_ok=True)
    targets = (options.target,) if options.target else TARGETS
    if not options.collect:
        if pa.__version__ != PYARROW_VERSION:
            raise RuntimeError(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
        if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
            raise RuntimeError(f"expected MoonBit compiler {MOONC_VERSION}")
        cache = options.cache.resolve()
        cache.mkdir(parents=True, exist_ok=True)
        fetch(cache, "MoonArrow")
        inputs = inputs_and_references(cache, cases)
    artifacts = {}
    for target in targets:
        path = options.output / f"{target}.json"
        if options.collect:
            artifact = json.loads(path.read_text(encoding="utf-8"))
        else:
            print(f"Measuring {target}", flush=True)
            command = build(cache, target)
            health_check(command)
            for smoke_case in smoke_inputs():
                row = run_case(command, *smoke_case)
                if any(row[stage]["status"] != "PASS" for stage in ("read", "write")):
                    raise RuntimeError(f"{target}: probe smoke test failed: {row}")
            check_missing_metadata(command)
            with ThreadPoolExecutor(max_workers=4) as workers:
                measured = list(workers.map(lambda args: run_case(command, *args), inputs))
            health_check(command)
            artifact = target_result(target, measured)
            path.write_text(json_report(artifact), encoding="utf-8")
        validate_target(target, artifact, cases)
        artifacts[target] = artifact
    if not options.target:
        report = markdown(artifacts, cases)
        (options.output / "CONFORMANCE.md").write_text(report, encoding="utf-8")
    if options.check:
        for target, artifact in artifacts.items():
            verify_baseline(target, artifact)
        if not options.target and report != (ROOT / "CONFORMANCE.md").read_text(encoding="utf-8"):
            raise RuntimeError("generated CONFORMANCE.md differs from the committed report")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, subprocess.SubprocessError, ValueError) as error:
        sys.exit(f"Conformance failed: {error}")
