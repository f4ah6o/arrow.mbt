#!/usr/bin/env python3
"""Gate per-buffer LZ4 IPC File encoding and Feather V2 interoperability."""

import argparse
import io
from pathlib import Path
from random import Random
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyarrow import feather

from arrow_reference import PYARROW_VERSION, reference
from conformance import MOONC_VERSION, TARGETS, checked, health_check, invoke, written_payload
from ipc_reader_conformance import column_model, field_model
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from ipc_writer_reference import EOS, verify_basic, verify_fixed, verify_framing
from typed_array_reference import build_probe


def require(condition, message):
    if not condition:
        raise ValueError(message)


def file_input(schema, batches):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, schema, metadata={b"footer": b"separate"}) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def output(command, mode, payload):
    response = invoke(command, "roundtrip", mode, payload)
    if response["kind"] != "ok":
        raise ValueError(f"{mode}: {response}")
    return written_payload(response)


def record_bodies(payload, compressed):
    """Independently verify footer blocks, frame lengths and contiguous buffers."""
    verify_framing(payload, "file")
    (footer, _), _ = schema_tables(payload, "file")
    root = footer.root()
    footer_start = len(payload) - 10 - len(footer.data)
    offset = 16 + struct.unpack_from("<i", payload, 12)[0]  # End of schema message.
    dictionaries = footer.ref(root, 2)
    require(dictionaries is None or footer.unpack("<I", dictionaries) == 0,
            "unexpected dictionary footer block")
    blocks = footer.ref(root, 3)
    count = footer.unpack("<I", blocks)
    for i in range(count):
        pos = blocks + 4 + i * 24
        start, metadata_size, body_size = struct.unpack_from("<qi4xq", footer.data, pos)
        require(start == offset and start % 8 == body_size % 8 == 0,
                f"misaligned or noncontiguous footer block {i}")
        marker, size = struct.unpack_from("<ii", payload, start)
        require(marker == -1 and size + 8 == metadata_size, "incorrect metadata block size")
        meta = SchemaBuffer(payload[start + 8:start + metadata_size])
        message = meta.root()
        require(meta.unpack("<B", meta.slot(message, 1)) == 3, "expected record batch")
        require(meta.unpack("<q", meta.slot(message, 3, 8)) == body_size,
                "message and footer body sizes differ")
        batch = meta.ref(message, 2)
        info = meta.ref(batch, 3)
        require((info is not None) == compressed, "incorrect BodyCompression presence")
        if compressed:
            for slot in (0, 1):
                value = meta.slot(info, slot)
                require(value is None or meta.unpack("<B", value) == 0,
                        "expected LZ4_FRAME / BUFFER")
        buffers = meta.ref(batch, 2)
        body_start = start + metadata_size
        offset = body_start + body_size
        rel = 0
        views = []
        for j in range(meta.unpack("<I", buffers)):
            buf, length = struct.unpack_from("<qq", meta.data, buffers + 4 + j * 16)
            require(buf == rel and 0 <= length <= body_size - rel, "wrong Buffer descriptor")
            stop = rel + length
            rel = (stop + 7) // 8 * 8
            require(payload[body_start + stop:body_start + rel] == bytes(rel - stop),
                    "wrong buffer padding")
            views.append(payload[body_start + buf:body_start + stop])
        require(rel == body_size, "incorrect final body padding")
        yield views
    require(offset == footer_start - len(EOS), "footer blocks do not end at EOS")


def frame_blocks(frame):
    """Check the standard frame envelope and return its block storage modes."""
    require(frame[:4] == b"\x04\x22\x4d\x18", "wrong LZ4 frame magic")
    flags = frame[4]
    require(flags >> 6 == 1 and not flags & 1, "wrong LZ4 frame version or dictionary")
    pos = 7 + (8 if flags & 8 else 0)
    modes = set()
    while (length := struct.unpack_from("<I", frame, pos)[0]) != 0:
        modes.add("stored" if length >> 31 else "compressed")
        pos += 4 + (length & 0x7fffffff) + (4 if flags & 16 else 0)
    pos += 4 + (4 if flags & 4 else 0)
    require(pos == len(frame), "encoded buffer must contain exactly one frame")
    return modes


def compare_buffers(encoded, uncompressed):
    kinds = set()
    block_modes = set()
    decoder = pa.Codec("lz4")
    for zipped in zip(record_bodies(encoded, True), record_bodies(uncompressed, False), strict=True):
        for wire, raw in zip(*zipped, strict=True):
            if not raw:
                require(not wire, "empty buffer has a prefix or payload")
                kinds.add("empty")
                continue
            declared, = struct.unpack_from("<q", wire)
            data = wire[8:]
            if declared == -1:
                require(data == raw, "uncompressed fallback does not contain the exact raw bytes")
                kinds.add("raw")
            else:
                require(declared == len(raw) and len(data) < len(raw), "wrong size or fallback")
                block_modes.update(frame_blocks(data))
                require(decoder.decompress(data, declared).to_pybytes() == raw,
                        "LZ4 frame does not decode to the exact raw bytes")
                kinds.add("framed")
    return kinds, block_modes


def compare_file(command, payload, expected, rows):
    encoded = output(command, "file-lz4", payload)
    uncompressed = output(command, "file", payload)
    actual = feather.read_table(io.BytesIO(encoded))
    actual.validate(full=True)
    require(actual.equals(expected, check_metadata=True), "Feather table or metadata differs")
    with pa.ipc.open_file(encoded) as reader, pa.ipc.open_file(payload) as source:
        require(reader.metadata == source.metadata, "footer metadata differs")
        require(reader.num_record_batches == len(rows), "batch count differs")
        for i in reversed(range(len(rows))):
            batch = reader.get_batch(i)
            require(batch.num_rows == rows[i] and batch.equals(source.get_batch(i), check_metadata=True),
                    f"random-access batch {i} differs")
    require(wire_schema(encoded, "file") == wire_schema(payload, "file"), "wire schema differs")
    kinds, block_modes = compare_buffers(encoded, uncompressed)
    return len(encoded), len(uncompressed), kinds, block_modes


def representative():
    # Reproduce the advisory's shape at runtime: wide integers, repeated UTF-8
    # status, and high-entropy fixed-width tokens.
    size = 8192
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("status", pa.string(), metadata={b"language": b"ja"}),
        pa.field("token", pa.binary(8)),
    ], metadata={b"fixture": b"arrow-022", b"empty": b""})
    tokens = Random(22).randbytes(8 * size)
    statuses = [None, "承認済み / approved", "確認待ち / pending", ""]
    return pa.Table.from_arrays([
        pa.array(range(2**53 + 1, 2**53 + 1 + size), type=pa.int64()),
        pa.array([statuses[i % len(statuses)] for i in range(size)]),
        pa.array([tokens[i:i + 8] for i in range(0, len(tokens), 8)], type=pa.binary(8)),
    ], schema=schema)


def verify(target):
    with TemporaryDirectory(prefix="arrow-ipc-lz4-") as directory:
        command = build_probe(Path(directory), target, name="ipc")
        health_check(command)
        table = representative()
        sink = io.BytesIO()
        feather.write_feather(table, sink, version=2, compression="lz4", chunksize=4096)
        payload = sink.getvalue()
        require(any(buf.startswith(b"\x04\x22\x4d\x18", 8) and struct.unpack_from("<q", buf)[0] > 0
                    for views in record_bodies(payload, True) for buf in views),
                "PyArrow Feather fixture must contain actual LZ4 frames")
        expected = reference(payload, "file", column_reader=column_model, field_reader=field_model)
        result = invoke(command, "read-lz4", "file", payload)
        require(result == {"kind": "ok", "data": expected}, "MoonBit Feather read differs")
        encoded, raw, kinds, _ = compare_file(command, payload, table, [4096, 4096])
        require(kinds == {"empty", "raw", "framed"}, "representative needs all buffer kinds")
        require(100 * encoded <= 65 * raw, f"compression exceeds 65%: {encoded}/{raw}")

        # The first 64 KiB is incompressible, the rest highly compressible.
        # This produces one standard frame that includes a stored block.
        mixed = Random(2022).randbytes(65536) + b"Z" * 160_000
        schema = pa.schema([("wide", pa.large_binary()), ("text", pa.large_string())])
        columns = [pa.array([mixed, b"", None], type=pa.large_binary()),
                   pa.array(["x" * 160_000, "", None], type=pa.large_string())]
        batch = pa.RecordBatch.from_arrays(columns, schema=schema)
        batches = [batch, batch.slice(1, 0), batch.slice(1, 2)]
        _, _, _, modes = compare_file(
            command, file_input(schema, batches), pa.Table.from_batches(batches), [3, 0, 2],
        )
        require(modes == {"stored", "compressed"}, "wide fixture needs both LZ4 block modes")
        compare_file(command, file_input(schema, []), pa.Table.from_batches([], schema=schema), [])

        # The established independent validators also cover the less common
        # scalar layouts, including old interval types and exact float bits.
        for fixture, validate in (("file-basic", verify_basic), ("file-fixed", verify_fixed)):
            original = written_payload(invoke(command, "write", fixture))
            compressed = output(command, "file-lz4", original)
            validate(compressed, "file")
            compare_buffers(compressed, original)
    print(f"{target}: Feather V2 both directions, {encoded}/{raw} bytes ({encoded / raw:.2%})")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    require(pa.__version__ == PYARROW_VERSION, f"expected PyArrow {PYARROW_VERSION}")
    require(f"moonc v{MOONC_VERSION} " in checked(["moon", "version", "--all"]),
            f"expected MoonBit compiler {MOONC_VERSION}")
    for target in (args.target,) if args.target else TARGETS:
        verify(target)
