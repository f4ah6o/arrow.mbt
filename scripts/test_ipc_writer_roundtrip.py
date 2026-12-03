"""Exercise the product round-trip gate independently of a MoonBit executable."""

import struct
import unittest

import pyarrow as pa

from arrow_reference import ipc_bytes
from ipc_writer_roundtrip import DIRECTORY, assess_writer, full_reference


class WriterRoundtripTests(unittest.TestCase):
    def case(self, name, file_format):
        extension = "arrow_file" if file_format == "file" else "stream"
        return {"id": f"{DIRECTORY}/generated_{name}.{extension}", "format": file_format}

    def response(self, payload):
        return {"kind": "ok", "hex": payload.hex()}

    def test_invalid_requires_exact_writer_error(self):
        for fmt in ("file", "stream"):
            for name, reason in (
                ("datetime", "Date64 value must represent a whole day"),
                ("decimal", "decimal value exceeds the declared precision"),
            ):
                case = self.case(name, fmt)
                correct = {"kind": "invalid", "stage": "roundtrip", "reason": reason}
                with self.subTest(name=name, format=fmt):
                    self.assertEqual(assess_writer(case, correct, None)["status"], "EXPECTED_INVALID")
                    for change in (
                        {"stage": "decode"}, {"reason": "other"}, {"kind": "unsupported"},
                        {"kind": "limit"}, {"kind": "process-error"},
                    ):
                        self.assertEqual(assess_writer(case, correct | change, None)["status"], "FAIL")
                    self.assertEqual(assess_writer(case, self.response(b""), None)["status"], "FAIL")

    def test_success_checks_schema_batch_boundaries_nulls_and_float_bits(self):
        schema = pa.schema([pa.field("f", pa.float32(), metadata={b"k": b"v"})], metadata={b"x": b"y"})

        def batch(bits, availability=b"\x03", batch_schema=schema):
            packing = pa.py_buffer(struct.pack("<II", *bits))
            array = pa.Array.from_buffers(pa.float32(), 2, [pa.py_buffer(availability), packing])
            return pa.RecordBatch.from_arrays([array], schema=batch_schema)

        bits = (0x7FC00003, 0x80000000)
        for fmt in ("file", "stream"):
            with self.subTest(format=fmt):
                case = self.case("primitive", fmt)
                original = ipc_bytes(schema, [batch(bits)], fmt)
                expected = full_reference(original, fmt)
                # A PyArrow-generated input is only used for testing the classifier.
                # The production Writer framing gate requires an EOS marker; PyArrow
                # files also contain one in the pinned version.
                self.assertEqual(assess_writer(case, self.response(original), expected)["status"], "PASS")
                changed = schema.with_metadata({b"x": b"changed"})
                for alternate_schema, batches in (
                    (schema, []),
                    (schema, [batch(bits).slice(0, 0)]),
                    (schema, [batch((0x7FC00009, bits[1]))]),
                    (schema, [batch((bits[0], 0))]),
                    (schema, [batch(bits, availability=b"\x01")]),
                    (changed, [batch(bits, batch_schema=changed)]),
                ):
                    alternate = ipc_bytes(alternate_schema, batches, fmt)
                    self.assertEqual(assess_writer(case, self.response(alternate), expected)["status"], "FAIL")
