import copy
from decimal import Decimal
import json
import sys
import unittest

from arrow_reference import ipc_bytes, pa, reference, smoke_inputs
from conformance import classify_read, compare, invoke, load_cases, validate_target, target_result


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
            reference(payload, "stream", "decimal-outside-precision")
        parsed = reference(payload, "stream", "date64-not-whole-days")
        self.assertEqual(parsed["batches"][0]["columns"], [["86400001"]])


if __name__ == "__main__":
    unittest.main()
