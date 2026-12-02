import copy
from decimal import Decimal
import json
import struct
import sys
import unittest

from arrow_reference import (
    ipc_bytes, map_smoke_payload, metadata_smoke_payload, missing_metadata_smoke,
    pa, reference, smoke_inputs,
)
from conformance import (
    assess_write, classify_read, compare, invoke, load_cases, markdown, target_result,
    validate_target,
)
from ipc_schema import wire_schema


class ProbeTests(unittest.TestCase):
    def measured_response(self, response, expectation="compare", expected=None):
        program = f"print({json.dumps(response)!r})"
        probe = [sys.executable, "-c", program]
        mode = "read" if expectation == "compare" else "regression"
        return classify_read(expectation, invoke(probe, mode), expected)

    def test_value_mismatch(self):
        expected = {"columns": [["9007199254740993", None]]}
        actual = {"columns": [["9007199254740992", None]]}
        measured = self.measured_response({"kind": "ok", "data": actual}, expected=expected)
        self.assertEqual(measured["status"], "FAIL")
        self.assertIn("$.columns[0][0]", measured["reason"])

    def test_typed_unsupported(self):
        response = {"kind": "unsupported", "stage": "decode", "reason": "compressed IPC body"}
        self.assertEqual(self.measured_response(response)["status"], "UNSUPPORTED")
        self.assertEqual(self.measured_response(response, "regression")["status"], "PASS")
        self.assertEqual(self.measured_response(response, "reject-version")["status"], "FAIL")
        response["reason"] = "IPC metadata version"
        self.assertEqual(self.measured_response(response, "reject-version")["status"], "PASS")

    def test_regression_outcomes_distinguish_rejections_from_decoding(self):
        for kind, outcome in (("invalid", "Invalid"), ("unsupported", "Unsupported"),
                              ("limit", "LimitExceeded"), ("ok", "Decoded")):
            with self.subTest(kind=kind):
                response = {"kind": kind}
                if kind != "ok":
                    response.update(stage="decode", reason="rejected input")
                self.assertEqual(self.measured_response(response, "regression")["outcome"], outcome)

    def test_report_keeps_four_groups_separate(self):
        cases = load_cases()
        rows = []
        for case in cases:
            row = {"id": case["id"], "read": {"status": "PASS"}}
            if case["expectation"] == "compare":
                row["write"] = {"status": "PASS"}
            elif case["expectation"] == "regression":
                row["read"]["outcome"] = "Unsupported"
            rows.append(row)
        report = markdown({"native": {"cases": rows}}, cases)
        self.assertIn("## 正常系 Reader 互換性", report)
        self.assertIn("## 正常系 Writer 書き戻し互換性", report)
        self.assertEqual(report.count("| native | 182 | 182 | 0 | 0 | 0 | 100.0% |"), 2)
        self.assertIn("| native | 137 | 0 | 0 | 137 | 0 | 0 |", report)
        self.assertIn("| native | 1 | 1 | 0 |", report)

    def test_only_decoder_rejections_pass_regression(self):
        response = {"kind": "invalid", "stage": "regression", "reason": "wrong column length"}
        self.assertEqual(self.measured_response(response, "regression")["status"], "FAIL")

    def test_crash(self):
        probe = [sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"]
        measured = classify_read("regression", invoke(probe, "regression"))
        self.assertEqual(measured, {"status": "FAIL", "reason": "probe crashed (exit -9)"})

    def test_timeout(self):
        probe = [sys.executable, "-c", "import time; time.sleep(3)"]
        measured = classify_read("regression", invoke(probe, "regression", timeout=0.1))
        self.assertEqual(measured, {"status": "FAIL", "reason": "probe timed out"})

    def test_bad_protocol(self):
        with self.assertRaisesRegex(RuntimeError, "invalid probe JSON"):
            invoke([sys.executable, "-c", "print('text')"], "read")

    def test_missing_case_rejected(self):
        cases = load_cases()
        incomplete = target_result("native", [{"id": case["id"]} for case in cases[1:]])
        with self.assertRaisesRegex(RuntimeError, "missing, extra or out-of-order cases"):
            validate_target("native", incomplete, cases)


class ReferenceTests(unittest.TestCase):
    def test_smoke_fixtures_have_expected_values(self):
        for case, _, value in smoke_inputs():
            with self.subTest(case=case["id"]):
                if case["id"].endswith(("map-names", "ordered-metadata")):
                    continue
                fields = value["schema"]["fields"]
                self.assertEqual([field["name"] for field in fields[:2]], ["duplicate", "duplicate"])
                self.assertEqual(fields[0]["metadata"], [["756e6974", "636f756e74"]])
                self.assertFalse(fields[0]["nullable"])
                if case["id"].endswith("no-batches"):
                    self.assertEqual(value["batches"], [])
                    continue
                empty, populated = value["batches"]
                self.assertEqual(empty["rows"], 0)
                self.assertEqual(empty["columns"], [[] for _ in fields])
                self.assertEqual(populated["columns"], [
                    ["-9223372036854775808", "9223372036854775807", "9007199254740993"],
                    ["0", "18446744073709551615", None],
                    ["nan", "2147483648", "0"],
                    ["nan", "9223372036854775808", "0"],
                    [None, None, None],
                    ["9223372036854775807", "-9223372036854775807", None],
                ])
                changed = copy.deepcopy(value)
                changed["batches"][1]["columns"][2][1] = "0"
                self.assertEqual(compare(value, changed)["status"], "FAIL")

    def test_decimal_keeps_all_digits(self):
        value = "1234567890123456789012345678901234567890.9876543210"
        array = pa.array([Decimal(value), None], type=pa.decimal256(50, 10))
        batch = pa.RecordBatch.from_arrays([array], names=["decimal"])
        payload = ipc_bytes(batch.schema, [batch], "file")
        self.assertEqual(reference(payload, "file")["batches"][0]["columns"], [[value, None]])

    def test_legacy_date_rule_is_scoped_and_preserves_value(self):
        array = pa.array([86400001], type=pa.int64()).view(pa.date64())
        batch = pa.RecordBatch.from_arrays([array], names=["date"])
        payload = ipc_bytes(batch.schema, [batch], "stream")
        with self.assertRaises(pa.ArrowInvalid):
            reference(payload, "stream")
        with self.assertRaises(pa.ArrowInvalid):
            reference(payload, "stream", {0: "decimal-outside-precision"})
        parsed = reference(payload, "stream", {0: "date64-not-whole-days"})
        self.assertEqual(parsed["batches"][0]["columns"], [["86400001"]])
        written = assess_write({"kind": "ok", "hex": payload.hex()}, parsed, {"format": "stream"})
        self.assertEqual(written["status"], "FAIL")
        self.assertIn("date64", written["reason"])

    def test_legacy_date_cannot_hide_invalid_utf8_in_another_column(self):
        date = pa.array([86400001], type=pa.int64()).view(pa.date64())
        invalid = pa.Array.from_buffers(pa.string(), 1, [
            None, pa.py_buffer(struct.pack("=ii", 0, 1)), pa.py_buffer(b"\xff"),
        ])
        batch = pa.RecordBatch.from_arrays([date, invalid], names=["date", "string"])
        payload = ipc_bytes(batch.schema, [batch], "stream")
        with self.assertRaisesRegex(pa.ArrowInvalid, "column 1: .*UTF8"):
            reference(payload, "stream", {0: "date64-not-whole-days"})

    def test_legacy_decimal_cannot_hide_precision_error_in_another_column(self):
        invalid = pa.Array.from_buffers(
            pa.decimal128(3, 2), 1, [None, pa.py_buffer((1000).to_bytes(16, "little"))],
        )
        batch = pa.RecordBatch.from_arrays([invalid, invalid], names=["legacy", "other"])
        payload = ipc_bytes(batch.schema, [batch], "file")
        with self.assertRaisesRegex(pa.ArrowInvalid, "column 1: Decimal"):
            reference(payload, "file", {0: "decimal-outside-precision"})

    def test_legacy_time_cannot_hide_another_out_of_range_value_in_same_column(self):
        invalid = pa.array([86400, 86401], type=pa.int32()).view(pa.time32("s"))
        batch = pa.RecordBatch.from_arrays([invalid], names=["time"])
        payload = ipc_bytes(batch.schema, [batch], "file")
        with self.assertRaisesRegex(pa.ArrowInvalid, "column 0: time32"):
            reference(payload, "file", {0: "time-end-of-day"})

    def test_map_keeps_wire_names_and_strict_other_fields(self):
        for file_format in ("file", "stream"):
            with self.subTest(file_format=file_format):
                payload = map_smoke_payload(file_format)
                value = reference(payload, file_format)
                fields = value["schema"]["fields"]
                entries, = fields[0]["children"]
                self.assertEqual(entries["name"], "members")
                self.assertEqual([field["name"] for field in entries["children"]], ["map_key", "map_value"])
                normalized = copy.deepcopy(value)
                normalized["schema"]["fields"][0]["children"][0]["name"] = "entries"
                self.assertEqual(compare(value, normalized)["status"], "FAIL")
                renamed = copy.deepcopy(value)
                renamed["schema"]["fields"][1]["name"] = "other"
                self.assertEqual(compare(value, renamed)["status"], "FAIL")

    def test_metadata_preserves_duplicates_empty_keys_and_empty_values(self):
        for file_format in ("file", "stream"):
            with self.subTest(file_format=file_format):
                metadata = [["647570", "6669727374"], ["647570", ""], ["", "656d7074792d6b6579"]]
                value = reference(metadata_smoke_payload(file_format), file_format)
                self.assertEqual(value["schema"]["metadata"], metadata)
                self.assertEqual(value["schema"]["fields"][0]["metadata"], metadata)
                dropped = copy.deepcopy(value)
                dropped["schema"]["metadata"].pop(0)
                self.assertEqual(compare(value, dropped)["status"], "FAIL")
                reordered = copy.deepcopy(value)
                reordered["schema"]["metadata"].reverse()
                self.assertEqual(compare(value, reordered)["status"], "FAIL")

    def test_writer_losing_duplicate_metadata_fails_readback_comparison(self):
        for file_format in ("file", "stream"):
            with self.subTest(file_format=file_format):
                expected = reference(metadata_smoke_payload(file_format), file_format)
                collapsed = {b"dup": b"", b"": b"empty-key"}
                schema = pa.schema([pa.field("field", pa.int32(), metadata=collapsed)], metadata=collapsed)
                payload = ipc_bytes(schema, [], file_format)
                result = assess_write({"kind": "ok", "hex": payload.hex()}, expected, {"format": file_format})
                self.assertEqual(result["status"], "FAIL")
                self.assertIn(".metadata", result["reason"])

    def test_missing_metadata_value_is_distinct_from_empty(self):
        for file_format in ("file", "stream"):
            with self.subTest(file_format=file_format):
                payload, _ = missing_metadata_smoke(file_format)
                raw = wire_schema(payload, file_format)
                self.assertEqual(raw["metadata"], [["6d697373696e67", None]])
                empty = copy.deepcopy(raw)
                empty["metadata"][0][1] = ""
                self.assertEqual(compare(raw, empty)["status"], "FAIL")
                with self.assertRaisesRegex(OSError, "custom_metadata.value"):
                    reference(payload, file_format)

    def test_file_metadata_must_match_in_header_and_footer(self):
        payload = metadata_smoke_payload("file")
        changed = payload.replace(b"empty-key", b"other-key", 1)
        with self.assertRaisesRegex(ValueError, "differ between header and footer"):
            wire_schema(changed, "file")

    def test_wire_schema_rejects_truncated_buffers(self):
        with self.assertRaisesRegex(ValueError, "truncated Arrow stream"):
            wire_schema(b"\xff" * 4, "stream")
        with self.assertRaisesRegex(ValueError, "invalid Arrow file envelope"):
            wire_schema(b"ARROW1", "file")


if __name__ == "__main__":
    unittest.main()
