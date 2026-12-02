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

from arrow_reference import PYARROW_VERSION, pa, reference, smoke_inputs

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
    exceptions = Counter(case["legacy_validation"] for case in cases if case["legacy_validation"])
    if (exceptions != {"date64-not-whole-days": 6, "decimal-outside-precision": 10}
            or any(case["legacy_validation"] and case["expectation"] != "compare" for case in cases)):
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
        keys = {"read": {"data"}, "write": {"hex"}, "health": {"protocol"}, "regression": set()}[mode]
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
        if path.endswith(".metadata"):
            expected = sorted(expected, key=repr)
            actual = sorted(actual, key=repr)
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
            return result("PASS", "decoded and validated all batches")
        if kind in ARROW_ERRORS and stage == "decode":
            return result("PASS", f"decode {kind}: {reason}")
    elif expectation == "reject-version":
        if (kind == "unsupported" and stage == "decode"
                and reason in ("IPC metadata version", "footer metadata version")):
            return result("PASS", f"decode unsupported: {reason}")
        if kind == "ok":
            return result("FAIL", "accepted future metadata version")
    return result("FAIL", f"{stage} {kind}: {reason}" if stage else reason)


def assess_write(response, expected, case):
    kind = response["kind"]
    if kind != "ok":
        stage = response.get("stage")
        status = "UNSUPPORTED" if kind == "unsupported" and stage == "write" else "FAIL"
        reason = response["reason"]
        return result(status, f"{stage} {kind}: {reason}" if stage else reason)
    if not isinstance(response["hex"], str):
        raise RuntimeError("invalid write response payload")
    try:
        payload = bytes.fromhex(response["hex"])
    except ValueError as error:
        raise RuntimeError("invalid write response hex") from error
    try:
        readback = reference(payload, case["format"], case["legacy_validation"] or None)
    except (pa.ArrowException, ValueError, OverflowError) as error:
        return result("FAIL", f"PyArrow readback: {error}")
    return compare(expected, readback)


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
                expected = reference(payload, case["format"], case["legacy_validation"] or None)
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
            if (record.keys() != {"status", "reason"} or record["status"] not in STATES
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


def markdown(artifacts):
    lines = [
        "# IPC 互換性ベースライン",
        "",
        "このレポートは `scripts/conformance.py` が生成する。",
        "",
        f"- MoonBit コンパイラ `{MOONC_VERSION}`",
        f"- PyArrow `{PYARROW_VERSION}`",
        *[f"- {name} `{rev}`" for name, (_, rev) in UPSTREAMS.items()],
        "",
        "## 読み取り",
        "",
        "正常系 182 件、クラッシュ回帰 137 件、将来のメタデータバージョンの拒否 1 件を含む。",
        "クラッシュ回帰と将来バージョンのケースでは、期待した拒否も PASS に含める。",
        "",
    ]
    for stage in ("read", "write"):
        if stage == "write":
            lines.extend([
                "", "## 書き戻し", "",
                "正常系 182 件が対象。読み取りが PASS の場合に入力と同じ形式で書き戻し、PyArrow で照合する。",
                "",
            ])
        lines.extend([
            "| Target | Total | PASS | FAIL | UNSUPPORTED | SKIP |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ])
        for target, artifact in artifacts.items():
            counts = Counter(row[stage]["status"] for row in artifact["cases"] if stage in row)
            if counts.total() != (320 if stage == "read" else 182):
                raise RuntimeError(f"{target}: wrong result count for {stage}")
            cells = [target, counts.total(), *(counts[state] for state in STATES)]
            lines.append("| " + " | ".join(map(str, cells)) + " |")
    lines.extend([
        "", "ケース別の判定と理由は固定ベースラインに収録する。", "",
        *[f"- [{target}](conformance/baseline/{target}.json)" for target in artifacts],
        "", "[入力のマニフェスト](conformance/manifest.tsv) には SHA-256 と旧フィクスチャ 16 件の検証例外を記録する。",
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
            with ThreadPoolExecutor(max_workers=4) as workers:
                measured = list(workers.map(lambda args: run_case(command, *args), inputs))
            health_check(command)
            artifact = target_result(target, measured)
            path.write_text(json_report(artifact), encoding="utf-8")
        validate_target(target, artifact, cases)
        artifacts[target] = artifact
    if not options.target:
        report = markdown(artifacts)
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
