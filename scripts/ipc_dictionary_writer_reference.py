#!/usr/bin/env python3
"""Check dictionary IPC Reader and Writer behavior against PyArrow."""

import argparse
import hashlib
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from arrow_reference import PYARROW_VERSION, reference, type_descriptor
from conformance import (
    MOONC_VERSION, ROOT, TARGETS, checked, fetch, health_check, invoke, load_cases, load_inputs,
    written_payload,
)
from ipc_schema import SchemaBuffer, schema_tables, wire_schema
from ipc_reader_conformance import column_model, field_model
from ipc_writer_reference import READERS, verify_framing
from typed_array_reference import build_probe


OFFICIAL_UNSIGNED = {
    f"data/arrow-ipc-stream/integration/1.0.0-littleendian/generated_dictionary_unsigned.{extension}"
    for extension in ("arrow_file", "stream")
}

INDEX_TYPES = (
    pa.int32(), pa.int32(), pa.int8(), pa.uint8(), pa.int16(), pa.uint16(),
    pa.uint32(), pa.int64(), pa.uint64(),
)


def stable_batches():
    encoded = pa.array(["日本語", "", None, "終", "日本語", ""]).dictionary_encode()
    columns = [pa.array([1, 2, 3, 4, 5, 6], type=pa.int32())]
    fields = [pa.field("number", pa.int32(), nullable=False)]
    for i, dtype in enumerate(INDEX_TYPES):
        values = encoded.dictionary
        indices = encoded.indices
        if dtype == pa.uint8():
            # Exercise a valid index with the high bit set.
            values = pa.array([str(j) for j in range(256)])
            indices = pa.array([255, 128, None, 127, 255, 0])
        elif i == len(INDEX_TYPES) - 1:
            # A valid index selecting a null value is distinct from a null index.
            values = pa.array([None, "", "終"])
            indices = pa.array([0, 2, None, 1, 2, 0])
        column = pa.DictionaryArray.from_arrays(indices.cast(dtype), values, ordered=i % 3 != 2)
        columns.append(column)
        fields.append(pa.field("duplicate", column.type, metadata={b"cat": b""}))

    schema = pa.schema(fields, metadata={b"fixture": "日本語".encode(), b"empty": b""})
    batch = pa.record_batch(columns, schema=schema)
    # The first two fields have the same name, type and dictionary contents.
    return schema, [batch.slice(1, 0), batch.slice(1, 4), batch.slice(4, 0), batch.slice(4, 2)]


def encode(schema, batches, file_format, **kwargs):
    sink = pa.BufferOutputStream()
    writer = {"file": pa.ipc.new_file, "stream": pa.ipc.new_stream}[file_format]
    with writer(sink, schema, **kwargs) as output:
        for batch in batches:
            output.write_batch(batch)
    return sink.getvalue().to_pybytes()


def scalar(buf, table, slot, fmt):
    offset = buf.slot(table, slot, struct.calcsize(fmt))
    return 0 if offset is None else buf.unpack(fmt, offset)


def field_dictionary_ids(buf, fields):
    for field in fields:
        if (encoding := buf.ref(field, 4)) is not None:
            yield scalar(buf, encoding, 0, "<q")
        yield from field_dictionary_ids(buf, buf.vector(field, 5))


def verify_messages(payload, file_format, dictionary_ids, batch_count, *, dictionaries_before_batches=None):
    verify_framing(payload, file_format)
    tables = schema_tables(payload, file_format)
    for buf, schema in tables:
        ids = list(field_dictionary_ids(buf, buf.vector(schema, 1)))
        if ids != dictionary_ids:
            raise ValueError(f"unexpected dictionary field IDs: {ids}")
        if buf.ref(schema, 3) is not None:
            raise ValueError("unexpected schema features")

    offset = 8 if file_format == "file" else 0
    if dictionaries_before_batches is None:
        dictionaries_before_batches = [[] for _ in range(batch_count)]
        if batch_count:
            dictionaries_before_batches[0] = [(dictionary_id, None) for dictionary_id in dictionary_ids]
    if len(dictionaries_before_batches) != batch_count:
        raise ValueError("expected dictionary IDs for every batch")
    # For dictionary frames, None denotes a full definition. An integer
    # denotes a delta and the exact number of appended values on the wire.
    messages = [(1, None, None)]
    for dictionaries in dictionaries_before_batches:
        messages.extend((2, dictionary_id, delta_rows) for dictionary_id, delta_rows in dictionaries)
        messages.append((3, None, None))
    blocks = {2: [], 3: []}
    for expected_tag, expected_id, delta_rows in messages:
        marker, size = struct.unpack_from("<ii", payload, offset)
        if marker != -1 or size <= 0 or size % 8:
            raise ValueError("incorrect IPC frame prefix or alignment")
        metadata_size = 8 + size
        buf = SchemaBuffer(payload[offset + 8:offset + metadata_size])
        message = buf.root()
        tag = scalar(buf, message, 1, "<B")
        body_size = scalar(buf, message, 3, "<q")
        if tag != expected_tag or body_size < 0 or body_size % 8:
            raise ValueError("incorrect IPC message order, body size or alignment")
        if tag == 2:
            header = buf.ref(message, 2)
            if (scalar(buf, header, 0, "<q") != expected_id
                    or scalar(buf, header, 2, "<B") != int(delta_rows is not None)):
                raise ValueError("incorrect dictionary message ID or delta flag")
            if delta_rows is not None and scalar(buf, buf.ref(header, 1), 0, "<q") != delta_rows:
                raise ValueError("incorrect dictionary delta row count")
        if tag in blocks:
            header = buf.ref(message, 2)
            batch = buf.ref(header, 1) if tag == 2 else header
            if buf.ref(batch, 3) is not None:
                raise ValueError("unexpected compressed batch body")
            blocks[tag].append((offset, metadata_size, body_size))
        offset += metadata_size + body_size

    footer_size = struct.unpack_from("<i", payload, len(payload) - 10)[0] if file_format == "file" else 0
    eos_end = len(payload) - (footer_size + 10 if file_format == "file" else 0)
    if offset + 8 != eos_end:
        raise ValueError("unexpected frames or incorrect frame lengths")
    if file_format == "file":
        footer, _ = tables[0]
        for tag, expected in blocks.items():  # Footer slots 2 and 3.
            vector = footer.ref(footer.root(), tag)
            count = footer.unpack("<I", vector) if vector is not None else 0
            actual = [struct.unpack_from("<qi4xq", footer.data, vector + 4 + i * 24)
                      for i in range(count)]
            if actual != expected:
                raise ValueError(f"incorrect File footer block offsets or lengths for tag {tag}")


def index_bytes(indices):
    width = indices.type.bit_width // 8
    return memoryview(indices.buffers()[1]).cast("B")[
        indices.offset * width:(indices.offset + len(indices)) * width
    ]


def parquet_list_dictionary_batches(rows, batch_size, *, row_group_size=None):
    table = pa.table({"tags": pa.array(rows, type=pa.list_(pa.string()))})
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, row_group_size=row_group_size)
    parquet = pq.ParquetFile(sink.getvalue(), read_dictionary=["tags.list.element"])
    return list(parquet.iter_batches(batch_size=batch_size))


def verify_list_dictionary_output(payload, file_format, schema, batches, ids, *,
                                  dictionaries_before_batches=None):
    verify_messages(payload, file_format, ids, len(batches),
                    dictionaries_before_batches=dictionaries_before_batches)
    with READERS[file_format](payload) as reader:
        assert reader.schema.equals(schema, check_metadata=True)
        if file_format == "file":
            assert reader.num_record_batches == len(batches)
            order = range(len(batches) - 1, -1, -1)
            actual = [reader.get_batch(index) for index in order]
            batches = [batches[index] for index in order]
        else:
            actual = list(reader)
        for batch, expected in zip(actual, batches, strict=True):
            batch.validate(full=True)
            assert batch.num_rows == expected.num_rows
            for column, source in zip(batch.columns, expected.columns, strict=True):
                assert column.to_pylist() == source.to_pylist()
                assert column.type == source.type
                if isinstance(source, pa.ListArray):
                    offsets = source.offsets.to_pylist()
                    first, last = offsets[0], offsets[-1]
                    assert column.offsets.to_pylist() == [offset - first for offset in offsets]
                    assert column.is_null().equals(source.is_null())
                    source = source.values.slice(first, last - first)
                    column = column.values
                assert column.indices.equals(source.indices)
                assert index_bytes(column.indices) == index_bytes(source.indices)
                assert column.dictionary.equals(source.dictionary)


def verify_list_dictionary_writer(command, target):
    rows = [["web", "etl"], [], None, ["web", None], ["etl", "web"]]
    batches = parquet_list_dictionary_batches(rows, 3)
    schema = batches[0].schema
    assert schema == pa.schema([("tags", pa.list_(pa.field(
        "element", pa.dictionary(pa.int32(), pa.string()),
    )))])
    assert [batch.num_rows for batch in batches] == [3, 2]
    assert [row for batch in batches for row in batch.column(0).to_pylist()] == rows
    assert [batch.column(0).values.dictionary.to_pylist() for batch in batches] == [
        ["web", "etl"], ["web", "etl"],
    ]
    pinned = {
        "file": (1194, "3a81105ca9ab5c382c9de9b804767768eb198f37f81158f9342ba35a33abdc78"),
        "stream": (880, "50541d6efbb3f79a1a5b4214183e0a006515eeb31319c68097074500570aa4a7"),
    }
    # Place a top-level dictionary at ordinal 1, which is the List element's
    # ID in the single-column case. Its dictionary and index layout differ.
    def with_top_dictionary(batch):
        top = pa.DictionaryArray.from_arrays(
            pa.array([0, None, 0][:batch.num_rows], type=pa.int16()), pa.array(["top"]),
            ordered=True,
        )
        return batch.append_column("top", top)

    mixed = [with_top_dictionary(batch) for batch in [batches[0].slice(1, 0), *batches]]
    outputs = []
    for input_format, (size, digest) in pinned.items():
        payload = encode(schema, batches, input_format)
        assert (len(payload), hashlib.sha256(payload).hexdigest()) == (size, digest)
        cases = (
            (payload, schema, batches, [1]),
            (encode(schema, [], input_format), schema, [], [1]),
            (encode(mixed[0].schema, mixed, input_format), mixed[0].schema, mixed, [2, 1]),
        )
        for output_format in READERS:
            route = input_format if input_format == output_format else f"{input_format}-to-{output_format}"
            for index, (source, case_schema, expected, ids) in enumerate(cases):
                result = invoke(command, "roundtrip", route, source)
                output = written_payload(result)
                verify_list_dictionary_output(output, output_format, case_schema, expected, ids)
                if index == 0:
                    outputs.append(f"{route}={len(output)} B")
        sliced = written_payload(invoke(command, "roundtrip", f"{input_format}-slice", payload))
        verify_list_dictionary_output(sliced, input_format, schema,
                                      [batch.slice(1) for batch in batches], [1])

    reordered = parquet_list_dictionary_batches(
        [["web", "etl"], ["web", None], ["etl", "web"], ["etl", None]], 2, row_group_size=2,
    )
    assert [batch.column(0).values.dictionary.to_pylist() for batch in reordered] == [
        ["web", "etl"], ["etl", "web"],
    ]
    assert [batch.column(0).values.indices.to_pylist() for batch in reordered] == [
        [0, 1, 0, None], [0, 1, 0, None],
    ]
    stream = encode(schema, reordered, "stream", options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=False))
    assert (len(stream), hashlib.sha256(stream).hexdigest()) == (
        1088, "225720251691ba0e5e41cd194317a3e3057f71e5c70073b63242ec5b3e08e1f7",
    )
    a, b = reordered
    zero = [a, b.slice(1, 0)]
    replacement_frames = [[(1, None)], [(1, None)]]
    # Use Stream input for the File rejection too. PyArrow's File producer
    # also rejects full dictionary replacement.
    for payload, expected in ((stream, reordered), (encode(schema, zero, "stream"), zero)):
        verify_messages(payload, "stream", [0], 2, dictionaries_before_batches=[[(0, None)], [(0, None)]])
        assert invoke(command, "roundtrip", "stream-to-file", payload) == {
            "kind": "unsupported", "stage": "roundtrip",
            "reason": "IPC writer requires stable dictionaries across batches",
        }
        result = invoke(command, "roundtrip", "stream", payload)
        assert result["kind"] == "ok", result
        output = written_payload(result)
        verify_list_dictionary_output(output, "stream", schema, expected, [1],
                                      dictionaries_before_batches=replacement_frames)
    sliced = written_payload(invoke(command, "roundtrip", "stream-slice", stream))
    verify_list_dictionary_output(sliced, "stream", schema, [a.slice(1), b.slice(1)], [1],
                                  dictionaries_before_batches=replacement_frames)

    for first_b in (b, b.slice(1, 0)):
        repeated = [
            with_top_dictionary(batch).append_column("stable_tags", a.column(0).slice(0, batch.num_rows))
            for batch in (a, a, first_b, b)
        ]
        mixed_schema = repeated[0].schema
        payload = encode(mixed_schema, repeated, "stream")
        output = written_payload(invoke(command, "roundtrip", "stream", payload))
        expected_frames = [[(3, None), (1, None), (4, None)], [], [(3, None)], []]
        verify_list_dictionary_output(output, "stream", mixed_schema, repeated, [3, 1, 4],
                                      dictionaries_before_batches=expected_frames)
    for route in ("stream-deltas", "stream-to-file-lz4"):
        assert invoke(command, "roundtrip", route, encode(schema, batches, "stream")) == {
            "kind": "unsupported", "stage": "roundtrip", "reason": "IPC writer type",
        }
    print(f"{target}: PyArrow Parquet List dictionary inputs, {', '.join(outputs)}. "
          "Full replacements, slices, zero rows, schema-only, independent IDs and refusals passed.",
          flush=True)


def verify_readback(payload, file_format, schema, batches):
    with READERS[file_format](payload) as reader:
        if not schema.equals(reader.schema, check_metadata=True):
            raise ValueError(f"changed dictionary IPC schema: {reader.schema}")
        if file_format == "file":
            if reader.num_record_batches != len(batches):
                raise ValueError("changed File batch count")
            actual = [reader.get_batch(i) for i in reversed(range(reader.num_record_batches))]
            batches = list(reversed(batches))
        else:
            actual = list(reader)
        for batch, expected in zip(actual, batches, strict=True):
            batch.validate(full=True)
            if batch.num_rows != expected.num_rows:
                raise ValueError("changed batch row count")
            for column, source in zip(batch.columns, expected.columns, strict=True):
                if isinstance(source, pa.DictionaryArray):
                    if not (column.type == source.type
                            and column.indices.equals(source.indices)
                            and index_bytes(column.indices) == index_bytes(source.indices)
                            and column.dictionary.equals(source.dictionary)):
                        raise ValueError("changed physical indices or dictionary values")
                elif not column.equals(source):
                    raise ValueError("changed non-dictionary column")


def verify_shared_input_id(command):
    column = pa.array(["日本語", None, ""]).dictionary_encode()
    batch = pa.record_batch([column, column], names=["cat", "cat"])
    source = encode(batch.schema, [batch], "stream")
    # Alias the second field to the first ID and remove its redundant
    # dictionary message to exercise the Reader's shared-ID behavior.
    (buf, schema), = schema_tables(source, "stream")
    first, second = [buf.ref(field, 4) for field in buf.vector(schema, 1)]
    first_id = scalar(buf, first, 0, "<q")
    second_slot = buf.slot(second, 0, 8)
    stream = pa.BufferReader(source)
    for _ in range(2):
        pa.ipc.read_message(stream)
    start = stream.tell()
    if pa.ipc.read_message(stream).type != "dictionary":
        raise ValueError("expected the redundant dictionary message")
    payload = bytearray(source[:start] + source[stream.tell():])
    struct.pack_into("<q", payload, 8 + second_slot, first_id)
    payload = bytes(payload)
    verify_readback(payload, "stream", batch.schema, [batch])
    for output_format in READERS:
        route = "stream" if output_format == "stream" else "stream-to-file"
        output = written_payload(invoke(command, "roundtrip", route, payload))
        verify_messages(output, output_format, [0, 1], 1)
        verify_readback(output, output_format, batch.schema, [batch])


def verify_replacements(command):
    def batch(left, right, indices, *, right_indices=None):
        left_indices = pa.array(indices, type=pa.uint8())
        right_indices = left_indices if right_indices is None else pa.array(right_indices, type=pa.uint8())
        columns = [
            pa.DictionaryArray.from_arrays(left_indices, left, ordered=True),
            pa.array(range(len(indices)), type=pa.int32()),
            pa.DictionaryArray.from_arrays(right_indices, right, ordered=True),
        ]
        return pa.record_batch(columns, names=["cat", "row", "cat"])

    a = pa.array(["日本語", None, ""])
    b = pa.array(["", "日本語", None])
    b_slice = pa.array(["outside", "", "日本語", None, "tail"]).slice(1, 3)
    extended = pa.array(["日本語", None, "", "🧪"])
    empty = pa.array([], type=pa.string())
    batches = [
        batch(a, a, [2, None, 1, 0]),
        batch(b, a, [1, None, 0, 2]),
        batch(b_slice, extended, [0, 2, None, 1], right_indices=[3, 2, 1, None]),
        batch(a, empty, []),
        batch(a, a, [1, 2, None, 0]),
    ]
    schema = batches[0].schema
    payload = encode(schema, batches, "stream")
    output = written_payload(invoke(command, "roundtrip", "stream", payload))
    verify_messages(output, "stream", [0, 2], len(batches),
                    dictionaries_before_batches=[
                        [(0, None), (2, None)], [(0, None)], [(2, None)],
                        [(0, None), (2, None)], [(2, None)],
                    ])
    verify_readback(output, "stream", schema, batches)
    if hashlib.sha256(output).hexdigest() != "7a7c7f90a7347d0e5131f1f638c15121e34fe0d3ac5e55e545b16297f840f4c2":
        raise ValueError("ordinary Utf8 replacement Writer bytes changed")
    delta = written_payload(invoke(command, "roundtrip", "stream-deltas", payload))
    verify_messages(delta, "stream", [0, 2], len(batches),
                    dictionaries_before_batches=[
                        [(0, None), (2, None)], [(0, None)], [(2, 1)],
                        [(0, None), (2, None)], [(2, 3)],
                    ])
    verify_readback(delta, "stream", schema, batches)
    if hashlib.sha256(delta).hexdigest() != "06be7570406aea5ff77930b7883b3a54de52398235e966fc5ac3270bfead2af7":
        raise ValueError("opt-in Utf8 replacement Writer bytes changed")

    for changed in (batches[1], batch(a, extended, [0, None, 1]), batch(a, empty, [])):
        payload = encode(schema, [batches[0], changed], "stream")
        result = invoke(command, "roundtrip", "stream-to-file", payload)
        if result != {"kind": "unsupported", "stage": "roundtrip",
                      "reason": "IPC writer requires stable dictionaries across batches"}:
            raise ValueError(f"unexpected File dictionary change result: {result}")


def verify_deltas(command, target):
    base = [f"category-{i:04d}" for i in range(2048)]
    extensions = [[], ["日本語", None, "", "unused"], ["日本語", "🧪"]]
    selections = [[2047, 0, None, 2], [2048, 2049, 2050, None], [2052, 2053, 0, 2050]]
    other = pa.DictionaryArray.from_arrays(pa.array([1, 0, None, 1], type=pa.int8()),
                                           pa.array(["", "留"]))
    schema = pa.schema([
        pa.field("cat", pa.dictionary(pa.int16(), pa.string(), ordered=True), metadata={b"key": b""}),
        pa.field("cat", other.type),
    ], metadata={b"fixture": "差分".encode()})
    batches = []
    for append, indices in zip(extensions, selections, strict=True):
        base.extend(append)
        column = pa.DictionaryArray.from_arrays(
            pa.array(indices, type=pa.int16()), pa.array(base), ordered=True,
        )
        batches.append(pa.record_batch([column, other], schema=schema))
    options = pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True)
    frames = [[(0, None), (1, None)], [(0, 4)], [(0, 2)]]
    payload = encode(schema, batches, "stream", options=options)
    verify_messages(payload, "stream", [0, 1], 3, dictionaries_before_batches=frames)
    verify_readback(payload, "stream", schema, batches)
    output = written_payload(invoke(command, "roundtrip", "stream", payload))
    verify_messages(output, "stream", [0, 1], 3, dictionaries_before_batches=[
        [(0, None), (1, None)], [(0, None)], [(0, None)],
    ])
    verify_readback(output, "stream", schema, batches)
    if wire_schema(output, "stream") != wire_schema(payload, "stream"):
        raise ValueError("changed dictionary delta wire schema metadata")
    # Measured from the default writer at 024058e before adding the opt-in path.
    if hashlib.sha256(output).hexdigest() != "f0d48c618e168cee4d0b77e0f09dc8463d1e841f9002956d8c218e392fa79a27":
        raise ValueError("default Writer bytes changed")
    delta = written_payload(invoke(command, "roundtrip", "stream-deltas", payload))
    verify_messages(delta, "stream", [0, 1], 3, dictionaries_before_batches=frames)
    verify_readback(delta, "stream", schema, batches)
    if wire_schema(delta, "stream") != wire_schema(payload, "stream"):
        raise ValueError("changed opt-in dictionary wire schema metadata")
    if len(delta) * 2 >= len(output):
        raise ValueError("expected the delta stream to be less than half the default size")
    if hashlib.sha256(delta).hexdigest() != "98f9a9a4774e7d8f0a2aa1e5f74cc1ce0378e3ddc79672258f4189bae7ebc7ca":
        raise ValueError("opt-in Utf8 delta Writer bytes changed")
    print(f"{target}: PyArrow source {len(payload)} B, MoonBit default {len(output)} B, "
          f"MoonBit opt-in {len(delta)} B", flush=True)

    payload = encode(schema, batches, "file", options=options)
    verify_messages(payload, "file", [0, 1], 3, dictionaries_before_batches=frames)
    # A File uses the final dictionary even for batches preceding the deltas.
    # The Stream checks above expect the original per-batch dictionary lengths.
    final_batches = [
        pa.record_batch([
            pa.DictionaryArray.from_arrays(
                column.indices, final.dictionary, ordered=column.type.ordered,
            )
            for column, final in zip(batch.columns, batches[-1].columns, strict=True)
        ], schema=schema)
        for batch in batches
    ]
    verify_readback(payload, "file", schema, final_batches)
    output = written_payload(invoke(command, "roundtrip", "file", payload))
    verify_messages(output, "file", [0, 1], len(batches))
    verify_readback(output, "file", schema, final_batches)
    if wire_schema(output, "file") != wire_schema(payload, "file"):
        raise ValueError("changed File dictionary delta wire schema metadata")


def nested_delta_batches(with_struct):
    batches = []
    list_dictionary = ["base", "初"]
    struct_dictionary = ["", "other"]
    for step, tail in enumerate(([], ["日本語", None], ["", "🧪"], ["unused", "末尾"], ["last", "終"])):
        list_dictionary.extend(tail)
        last = len(list_dictionary) - 1
        child = pa.DictionaryArray.from_arrays(
            pa.array([1, last, None, last - 1, 1, 0, 1], type=pa.int16()),
            pa.array(list_dictionary), ordered=True,
        )
        # Keep one physical index under the null List, an empty List, and
        # both a prefix and a suffix outside the nonzero slice.
        array = pa.ListArray.from_arrays(
            [0, 1, 4, 5, 5, 6, 7], child,
            mask=pa.array([False, False, True, False, False, False]),
        ).slice(1, 4)
        columns = [array]
        names = ["list"]
        if with_struct:
            if step:
                struct_dictionary.append(f"other-{step}")
            other = pa.DictionaryArray.from_arrays(
                pa.array([len(struct_dictionary) - 1, None, 0, 1], type=pa.int16()),
                pa.array(struct_dictionary),
            )
            columns.append(pa.StructArray.from_arrays([other], names=["item"]))
            names.append("struct")
        batches.append(pa.record_batch(columns, names=names))
    return batches


def nested_dictionary_snapshot(array):
    if isinstance(array, pa.ListArray):
        first, last = array.offsets[0].as_py(), array.offsets[-1].as_py()
        return [nested_dictionary_snapshot(array.values.slice(first, last - first))]
    if isinstance(array, pa.StructArray):
        return [nested_dictionary_snapshot(array.field(i)) for i in range(array.type.num_fields)]
    return {
        "type": type_descriptor(array.type),
        "index_type": type_descriptor(array.indices.type),
        "indices": [None if index is None else str(index) for index in array.indices.to_pylist()],
        "value_type": type_descriptor(array.dictionary.type),
        "values": column_model(array.dictionary),
    }


def verify_nested_file_delta(command, payload, batches, ids, delta_frames):
    verify_messages(payload, "file", ids, 5, dictionaries_before_batches=delta_frames)
    final = [nested_dictionary_snapshot(column)[0]["values"] for column in batches[-1].columns]
    assert [len(values) for values in final] == ([10, 6] if len(ids) == 2 else [10])
    snapshots = []
    for batch in batches:
        leaves = [nested_dictionary_snapshot(column)[0] for column in batch.columns]
        snapshots.append([[{**leaf, "values": values}]
                          for leaf, values in zip(leaves, final, strict=True)])
    with pa.ipc.open_file(payload) as reader:
        assert reader.schema.equals(batches[0].schema, check_metadata=True)
        assert reader.num_record_batches == len(batches)
        for index, batch in enumerate(batches):
            actual = reader.get_batch(index)
            actual.validate(full=True)
            assert actual.to_pylist() == batch.to_pylist()
            assert [nested_dictionary_snapshot(column) for column in actual.columns] == snapshots[index]

    expected = reference(payload, "file", column_reader=column_model, field_reader=field_model)
    assert invoke(command, "read-dictionaries", "file", payload) == {
        "kind": "ok", "data": expected, "dictionaries": snapshots,
    }
    order = [4, 3, 2, 1, 0, 4, 0]
    assert invoke(command, "read-dictionaries", "file-indexed", payload) == {
        "kind": "ok",
        "data": {**expected, "batches": [expected["batches"][index] for index in order]},
        "dictionaries": [snapshots[index] for index in order],
    }


def verify_nested_deltas(command, target):
    for with_struct in (False, True):
        batches = nested_delta_batches(with_struct)
        schema = batches[0].schema
        ids = [0, 1] if with_struct else [0]
        full_frames = [[(i, None) for i in ids]] * 5
        tails = [(0, 2), (1, 1)] if with_struct else [(0, 2)]
        delta_frames = [full_frames[0]] + [tails] * 4
        snapshots = [[nested_dictionary_snapshot(column) for column in batch.columns] for batch in batches]
        full = encode(schema, batches, "stream", options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=False))
        expected = reference(full, "stream", column_reader=column_model, field_reader=field_model)
        if invoke(command, "read", "stream", full) != {"kind": "ok", "data": expected}:
            raise ValueError(f"{target}: nested dictionary full replacements failed the zero-copy gate")
        delta_options = pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True)
        delta = encode(schema, batches, "stream", options=delta_options)
        for payload, frames in ((full, full_frames), (delta, delta_frames)):
            verify_messages(payload, "stream", ids, 5, dictionaries_before_batches=frames)
            verify_readback(payload, "stream", schema, batches)
            with pa.ipc.open_stream(payload) as reader:
                actual = [[nested_dictionary_snapshot(column) for column in batch.columns] for batch in reader]
            if actual != snapshots:
                raise ValueError("PyArrow nested dictionary snapshot differs from its input")
            result = invoke(command, "read-dictionaries", "stream", payload)
            if result != {"kind": "ok", "data": expected, "dictionaries": snapshots}:
                raise ValueError(f"{target}: nested dictionary types, indices, or snapshots differ ({result.get('kind')})")

        file = encode(schema, batches, "file", options=delta_options)
        verify_nested_file_delta(command, file, batches, ids, delta_frames)

        refusals = {"stream-deltas": "IPC writer type"}
        if with_struct:
            refusals["stream"] = "IPC writer type"
        else:
            # The ordinary Writer emits complete per-batch dictionaries even
            # when the input defines each extension with a delta.
            for payload in (full, delta):
                output = written_payload(invoke(command, "roundtrip", "stream", payload))
                verify_list_dictionary_output(
                    output, "stream", schema, batches, [1],
                    dictionaries_before_batches=[[(1, None)] for _ in batches],
                )
                assert invoke(command, "read-dictionaries", "stream", output) == {
                    "kind": "ok", "data": expected, "dictionaries": snapshots,
                }
            refusals["stream-to-file"] = "IPC writer requires stable dictionaries across batches"
            refusals["stream-to-file-lz4"] = "IPC writer type"
            print(f"{target}: ordinary List dictionary Stream preserved all snapshots "
                  "and emitted five full definitions from both inputs", flush=True)
        for payload in (full, delta):
            for route, reason in refusals.items():
                result = invoke(command, "roundtrip", route, payload)
                assert result == {"kind": "unsupported", "stage": "roundtrip", "reason": reason}, (
                    route, result.get("kind"), result.get("stage"), result.get("reason"),
                )
        print(f"{target}: PyArrow nested Stream with {len(ids)} dictionary ID(s), "
              f"5 batches, {len(ids) * 4} delta frames, full {len(full)} B, delta {len(delta)} B", flush=True)
        print(f"{target}: PyArrow nested File with {len(ids)} dictionary ID(s), "
              f"5 batches, {len(ids) * 4} delta frames, {len(file)} B, full and indexed reads", flush=True)


def int64_delta_batches(base_size):
    root = [None, -(2**63), 2**63 - 1, 2**53 + 1]
    root.extend(2**53 + 8 + i for i in range(base_size - len(root)))
    nested = [None, 0, -(2**53 + 1), -(2**63)]

    def dictionary(indices, values, *, ordered=False):
        return pa.DictionaryArray.from_arrays(pa.array(indices, type=pa.int16()),
                                              pa.array(values, type=pa.int64()), ordered=ordered)

    batches = []
    for step in range(5):
        if step:
            root.append(step)
            nested.append(100 + step)
        code = dictionary([len(root) - 1, None, 0, 3], root)
        # The null List hides a live child index. Its following empty List
        # spans no children. The final List starts with a null child index.
        child = dictionary([len(nested) - 1, 1, 3, None, 2], nested, ordered=True)
        events = pa.ListArray.from_arrays([0, 2, 3, 3, 5], child,
                                          mask=pa.array([False, True, False, False]))
        batches.append(pa.record_batch([code, events], names=["code", "event_codes"]))
    return batches


def verify_int64_deltas(command, target, external=None):
    batches = int64_delta_batches(4096 if external else 12)
    schema = batches[0].schema
    full = [(0, None), (1, None)]
    tail = [(0, 1), (1, 1)]
    for file_format, emit in (("file", True), ("stream", True), ("stream", False)):
        if external:
            payload = (external / f"{file_format}-{emit}.arrow").read_bytes()
        else:
            payload = encode(schema, batches, file_format,
                             options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=emit))
        verify_messages(payload, file_format, [0, 1], len(batches),
                        dictionaries_before_batches=[full] + [tail if emit else full] * 4)
        order = list(range(len(batches)))
        snapshots = []
        with READERS[file_format](payload) as reader:
            assert reader.schema.equals(schema, check_metadata=True)
            actual = ([reader.get_batch(i) for i in range(reader.num_record_batches)]
                      if file_format == "file" else list(reader))
        # Inspect snapshots only after every batch has been read.
        for batch, original in zip(actual, batches, strict=True):
            assert batch.to_pylist() == original.to_pylist()
            assert batch.column(1).offsets.equals(original.column(1).offsets)
            observed = [nested_dictionary_snapshot(column) for column in batch.columns]
            expected = [nested_dictionary_snapshot(column) for column in original.columns]
            if file_format == "file":
                expected[0]["values"] = column_model(batches[-1].column(0).dictionary)
                expected[1][0]["values"] = column_model(batches[-1].column(1).values.dictionary)
            assert observed == expected
            snapshots.append(expected)

        data = reference(payload, file_format, column_reader=column_model, field_reader=field_model)
        if file_format == "file":
            order = order[::-1] + [order[-1], order[0]]
            assert invoke(command, "read-dictionaries", "file-indexed", payload) == {
                "kind": "ok",
                "data": {**data, "batches": [data["batches"][i] for i in order]},
                "dictionaries": [snapshots[i] for i in order],
            }
        mode = "read-dictionaries" if emit else "read"
        expected = {"kind": "ok", "data": data}
        if emit:
            expected["dictionaries"] = snapshots
        assert invoke(command, mode, file_format, payload) == expected
        if file_format == "stream" and not emit:
            assert invoke(command, "read-dictionaries", file_format, payload) == {
                **expected, "dictionaries": snapshots,
            }
    source = "external" if external else "generated"
    print(f"{target}: {source} Int64 dictionaries, File indexed reads, Stream snapshots "
          "and full replacements match PyArrow", flush=True)


INT64_WRITER_INPUTS = {
    "stream": (68544, "4983cdbaf65cca15ed6d87e3b39aea597bba9f85f55c9b6d3c82b7ae9b91e6c4"),
    "file": (68858, "d11db91ea438acbb87fd9d7bc8253b0ac5bb42317e1184df9111061d74c93b9a"),
}


def int64_replacement_reference():
    # Encode each partition independently, including the two equal B dictionaries.
    a = [-(2**63), 2**53 + 1, 42]
    b = [2**53 + 1, -(2**53 + 1), 42]
    batches = []
    for part, domain in enumerate((a, b, b, [*b, 2**63 - 1], a)):
        values = [*domain, *(None if i % 97 == 0 else domain[i % len(domain)]
                             for i in range(len(domain), 4096))]
        plain = pa.array(values, type=pa.int64())
        column = pc.dictionary_encode(plain)
        assert column.type == pa.dictionary(pa.int32(), pa.int64())
        assert column.null_count == 42
        assert column.dictionary.to_pylist() == domain
        assert column.dictionary_decode().equals(plain)
        slices = pa.array([part] * len(column), type=pa.int32())
        batches.append(pa.record_batch([column, slices], names=["category_id", "slice_id"]))
    schema = batches[0].schema
    payload = encode(schema, batches, "stream")
    if (len(payload), hashlib.sha256(payload).hexdigest()) != (
        168344, "fb0fdb1b5846ea68e9aff531c463ddf6f021aa9998c631819cc27623b0a74ef4",
    ):
        raise ValueError("regenerated PyArrow Int64 replacement Stream differs from the pinned input")
    return payload, schema, batches


def verify_int64_replacements(command, target, output_dir=None):
    payload, schema, batches = int64_replacement_reference()
    frames = [[(0, None)], [(0, None)], [], [(0, None)], [(0, None)]]
    output = written_payload(invoke(command, "roundtrip", "stream", payload))
    expected = {
        "kind": "ok",
        "data": reference(payload, "stream", column_reader=column_model, field_reader=field_model),
        "dictionaries": [[nested_dictionary_snapshot(batch.column(0)), []] for batch in batches],
    }
    for stream in (payload, output):
        verify_messages(stream, "stream", [0], 5, dictionaries_before_batches=frames)
        verify_readback(stream, "stream", schema, batches)
        assert invoke(command, "read-dictionaries", "stream", stream) == expected
    assert wire_schema(output, "stream") == wire_schema(payload, "stream")

    assert invoke(command, "roundtrip", "stream-to-file", payload) == {
        "kind": "unsupported", "stage": "roundtrip",
        "reason": "IPC writer requires stable dictionaries across batches",
    }
    for stream in (payload, encode(schema, [], "stream")):
        assert invoke(command, "roundtrip", "stream-deltas", stream) == {
            "kind": "unsupported", "stage": "roundtrip",
            "reason": "IPC writer requires Utf8 dictionary values",
        }
    if output_dir is not None:
        (output_dir / f"{target}-int64-replacement.arrows").write_bytes(output)
    print(f"{target}: 5 × 4096 rows and 4 full Int64 dictionaries match PyArrow", flush=True)


def verify_int64_writer(command, target, output_dir=None):
    codes = [-(2**63), -(2**53 + 1), -14, 0, 42, 2**53 + 1, 2**63 - 1]
    plain = pa.array([None if i % 97 == 0 else codes[i % len(codes)] for i in range(16384)],
                     type=pa.int64())
    encoded = pc.dictionary_encode(plain)
    assert encoded.type == pa.dictionary(pa.int32(), pa.int64())
    assert encoded.dictionary_decode().equals(plain)

    def batches(column):
        return pa.table({"category_id": column}).to_batches(max_chunksize=4096)

    source = batches(encoded)
    schema = source[0].schema
    assert [batch.num_rows for batch in source] == [4096] * 4
    plain_batches = batches(plain)
    plain_sizes = {fmt: len(encode(plain_batches[0].schema, plain_batches, fmt)) for fmt in READERS}
    for input_format, pinned in INT64_WRITER_INPUTS.items():
        payload = encode(schema, source, input_format)
        if (len(payload), hashlib.sha256(payload).hexdigest()) != pinned:
            raise ValueError(f"regenerated PyArrow Int64 {input_format} differs from the pinned input")
        verify_messages(payload, input_format, [0], len(source))
        verify_readback(payload, input_format, schema, source)
        for output_format in READERS:
            route = input_format if input_format == output_format else f"{input_format}-to-{output_format}"
            output = written_payload(invoke(command, "roundtrip", route, payload))
            verify_messages(output, output_format, [0], len(source))
            verify_readback(output, output_format, schema, source)
            if wire_schema(output, output_format) != wire_schema(payload, input_format):
                raise ValueError("changed Int64 dictionary wire schema metadata")
            if output_format == "file":
                data = reference(payload, input_format, column_reader=column_model, field_reader=field_model)
                order = [3, 2, 1, 0, 3, 0]
                snapshots = [[nested_dictionary_snapshot(column) for column in batch.columns] for batch in source]
                assert invoke(command, "read-dictionaries", "file-indexed", output) == {
                    "kind": "ok",
                    "data": {**data, "batches": [data["batches"][i] for i in order]},
                    "dictionaries": [snapshots[i] for i in order],
                }
            plain_size = plain_sizes[output_format]
            if 100 * len(output) > 55 * plain_size:
                raise ValueError(f"{route}: {len(output)} B exceeds 55% of PyArrow plain {plain_size} B")
            if output_dir is not None:
                suffix = "arrow" if output_format == "file" else "arrows"
                (output_dir / f"{target}-{route}.{suffix}").write_bytes(output)
            print(f"{target} {route}: 16384 rows, 4 batches, one full dictionary; "
                  f"{len(output)} / {plain_size} B ({len(output) / plain_size:.2%})", flush=True)

    verify_int64_writer_edges(command)
    verify_nested_int64_writer_rejection(command)


def verify_int64_writer_edges(command):
    values = [-(2**63), None, 2**53 + 1, 2**63 - 1]
    index_types = INDEX_TYPES[1:]  # All eight signed and unsigned index types.
    columns = []
    for i, dtype in enumerate(index_types):
        categories = values + list(range(252)) if dtype == pa.uint8() else values
        indices = [3, None, 1, 255 if dtype == pa.uint8() else 2, 0]
        columns.append(pa.DictionaryArray.from_arrays(
            pa.array(indices, type=dtype), pa.array(categories, type=pa.int64()), ordered=i % 2 == 0,
        ))
    text = pa.array(["a", None, "", "a", "b"]).dictionary_encode()
    raw = pa.array([2**64 - 1, 2**63, None, 2**53 + 1, 0], type=pa.uint64())
    batch = pa.record_batch([*columns, raw, text], names=["code"] * len(columns) + ["raw", "text"])
    schema = batch.schema
    ids = [*range(len(columns)), len(columns) + 1]
    for batches in ([], [batch.slice(1, 0), batch.slice(1, 4), batch.slice(0, 2)]):
        payload = encode(schema, batches, "stream")
        for output_format, route in (("file", "stream-to-file"), ("stream", "stream")):
            output = written_payload(invoke(command, "roundtrip", route, payload))
            verify_messages(output, output_format, ids, len(batches))
            verify_readback(output, output_format, schema, batches)
        for route in ("stream-deltas", "stream-to-file-lz4"):
            result = invoke(command, "roundtrip", route, payload)
            assert (result.get("kind"), result.get("stage")) == ("unsupported", "roundtrip"), result

    root = pa.record_batch([columns[0]], names=["category_id"])
    for batches in ([], [root]):
        for input_format, route in (("file", "file-lz4"), ("stream", "stream-to-file-lz4")):
            payload = encode(root.schema, batches, input_format)
            result = invoke(command, "roundtrip", route, payload)
            assert (result["kind"], result.get("stage")) == ("unsupported", "roundtrip"), (route, result)

    # In a mixed Stream the Utf8 ID can still be replaced independently.
    new_text = pa.array(["c", None, "", "c", "d"]).dictionary_encode()
    update = pa.record_batch([*columns, raw, new_text], schema=schema)
    output = written_payload(invoke(command, "roundtrip", "stream", encode(schema, [batch, update], "stream")))
    verify_messages(output, "stream", ids, 2, dictionaries_before_batches=[
        [(dictionary_id, None) for dictionary_id in ids], [(ids[-1], None)],
    ])
    verify_readback(output, "stream", schema, [batch, update])

    for position in (0, len(columns) - 1):
        original = columns[position]
        changes = ([values[3], *values[1:3], values[0]], [*values, 17],
                   [*values[:2], 2**53, values[3]], [values[0], 0, *values[2:]])
        for changed in changes:
            update = list(batch.columns)
            update[position] = pa.DictionaryArray.from_arrays(
                original.indices, pa.array(changed, type=pa.int64()), ordered=original.type.ordered,
            )
            # A zero-row batch still carries its dictionary.
            changed_batch = pa.record_batch(update, schema=schema).slice(0, 0)
            payload = encode(schema, [batch, changed_batch], "stream")
            output = written_payload(invoke(command, "roundtrip", "stream", payload))
            verify_messages(output, "stream", ids, 2, dictionaries_before_batches=[
                [(dictionary_id, None) for dictionary_id in ids], [(position, None)],
            ])
            verify_readback(output, "stream", schema, [batch, changed_batch])
            assert invoke(command, "roundtrip", "stream-to-file", payload) == {
                "kind": "unsupported", "stage": "roundtrip",
                "reason": "IPC writer requires stable dictionaries across batches",
            }


def verify_nested_int64_writer_rejection(command):
    indices = pa.array([0, 1, None, 2, 0, 2], type=pa.int8())
    for values in (
        pa.array(["open", None, "closed"], type=pa.string()),
        pa.array([-(2**63), None, 2**53 + 1], type=pa.int64()),
    ):
        categories = pa.DictionaryArray.from_arrays(indices, values, ordered=True)
        entries = pa.StructArray.from_arrays([categories], names=["category"])
        lists = pa.ListArray.from_arrays(
            [0, 1, 4, 4, 5, 6], entries, mask=pa.array([False, False, False, True, False]),
        ).slice(1, 3)
        batch = pa.record_batch([lists], names=["entries"])
        batch.validate(full=True)
        for input_format in READERS:
            payload = encode(batch.schema, [batch], input_format)
            verify_messages(payload, input_format, [0], 1)
            for output_format in READERS:
                route = input_format if input_format == output_format else f"{input_format}-to-{output_format}"
                result = invoke(command, "roundtrip", route, payload)
                if values.type == pa.int64():
                    assert (result["kind"], result.get("stage")) == ("unsupported", "roundtrip"), (route, result)
                else:
                    output = written_payload(result)
                    verify_messages(output, output_format, [1], 1)
                    verify_readback(output, output_format, batch.schema, [batch])


def verify_rejections(command):
    arrays = [
        (pa.array([1, 2], type=dtype).dictionary_encode(), "IPC writer requires Utf8 dictionary values")
        for dtype in (pa.int32(), pa.uint64())
    ]
    arrays.extend(
        (pa.ListArray.from_arrays([0, 2], pa.array(values).dictionary_encode()), "IPC writer type")
        for values in ([b"a", b"a"], [1, 2])
    )
    for file_format in READERS:
        for array, reason in arrays:
            batch = pa.record_batch([array], names=["cat"])
            payload = encode(batch.schema, [batch], file_format)
            result = invoke(command, "roundtrip", file_format, payload)
            if result != {"kind": "unsupported", "stage": "roundtrip", "reason": reason}:
                raise ValueError(f"unexpected unsupported dictionary type result: {result}")

    # Int32 dictionary deltas remain unsupported, including nested columns.
    for nested in (False, True):
        batches = []
        for length in (2, 3):
            values = pa.array(range(length), type=pa.int32())
            column = pa.DictionaryArray.from_arrays(pa.array([length - 1], type=pa.int16()), values)
            if nested:
                column = pa.ListArray.from_arrays([0, 1], column)
            batches.append(pa.record_batch([column], names=["cat"]))
        for file_format in READERS:
            payload = encode(batches[0].schema, batches, file_format,
                             options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True))
            verify_messages(payload, file_format, [0], 2,
                            dictionaries_before_batches=[[(0, None)], [(0, 1)]])
            result = invoke(command, "roundtrip", file_format, payload)
            if result != {"kind": "unsupported", "stage": "decode", "reason": "IPC dictionary delta"}:
                raise ValueError(f"unexpected {file_format} dictionary delta result: {result}")


def verify_official_unsigned(command, inputs):
    for case, payload in inputs:
        file_format = case["format"]
        with READERS[file_format](payload) as reader:
            schema = reader.schema
            if file_format == "file":
                batches = [reader.get_batch(i) for i in range(reader.num_record_batches)]
            else:
                batches = list(reader)
        expected_types = [pa.uint8(), pa.uint16(), pa.uint32()]
        if ([field.type.index_type for field in schema] != expected_types
                or [batch.num_rows for batch in batches] != [7, 10]):
            raise ValueError("unexpected unsigned dictionary fixture shape")
        output = written_payload(invoke(command, "roundtrip", file_format, payload))
        verify_messages(output, file_format, [0, 1, 2], 2)
        verify_readback(output, file_format, schema, batches)
        if wire_schema(output, file_format) != wire_schema(payload, file_format):
            raise ValueError("changed unsigned dictionary wire schema metadata")


def verify(target, official_inputs):
    schema, batches = stable_batches()
    empty_type = pa.dictionary(pa.uint16(), pa.string(), ordered=True)
    empty = pa.DictionaryArray.from_arrays(pa.array([], type=pa.uint16()), pa.array([], type=pa.string()), ordered=True)
    empty_schema = pa.schema([("empty", empty_type)])
    cases = [
        (schema, batches, list(range(1, len(schema)))),
        (schema, [], list(range(1, len(schema)))),
        (empty_schema, [pa.record_batch([empty], schema=empty_schema)], [0]),
    ]
    with TemporaryDirectory(prefix="arrow-dictionary-writer-") as temp:
        command = build_probe(Path(temp), target, name="ipc")
        health_check(command)
        for input_format in READERS:
            for schema, batches, ids in cases:
                payload = encode(schema, batches, input_format)
                for output_format in READERS:
                    route = input_format if input_format == output_format else f"{input_format}-to-{output_format}"
                    result = invoke(command, "roundtrip", route, payload)
                    output = written_payload(result)
                    verify_messages(output, output_format, ids, len(batches))
                    verify_readback(output, output_format, schema, batches)
                    if wire_schema(output, output_format) != wire_schema(payload, input_format):
                        raise ValueError("changed wire schema metadata")
                if input_format == "stream":
                    delta = written_payload(invoke(command, "roundtrip", "stream-deltas", payload))
                    default = written_payload(invoke(command, "roundtrip", "stream", payload))
                    if delta != default:
                        raise ValueError("opt-in changed Stream bytes without any dictionary changes")
                    verify_readback(delta, "stream", schema, batches)
        verify_shared_input_id(command)
        verify_replacements(command)
        verify_deltas(command, target)
        verify_nested_deltas(command, target)
        verify_list_dictionary_writer(command, target)
        verify_int64_deltas(command, target)
        verify_int64_writer(command, target)
        verify_int64_replacements(command, target)
        verify_rejections(command)
        verify_official_unsigned(command, official_inputs)
        health_check(command)
    print(f"{target}: PyArrow validated dictionary File and Stream, full Stream replacements, "
          "opt-in Stream deltas, File deltas, and two pinned unsigned cases")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--cache", type=Path, default=ROOT / ".conformance")
    parser.add_argument("--int64-only", action="store_true", help="run the focused Reader checks without the corpus")
    parser.add_argument("--int64-external", type=Path, help="also compare external PyArrow Int64 reference files")
    parser.add_argument("--int64-writer-only", action="store_true",
                        help="run the Int64 Writer and Utf8 regression checks without the corpus")
    parser.add_argument("--int64-writer-output", type=Path, help="save the focused Writer outputs per target")
    parser.add_argument("--list-dictionary-only", action="store_true",
                        help="run only the Parquet List dictionary Writer checks")
    args = parser.parse_args()
    if not __debug__:
        parser.error("this verifier requires Python assertions; disable -O or PYTHONOPTIMIZE")
    if args.int64_writer_only:
        if args.int64_only:
            parser.error("--int64-writer-only conflicts with --int64-only")
        if args.int64_external is not None:
            parser.error("--int64-writer-only conflicts with --int64-external")
    elif args.int64_writer_output is not None:
        parser.error("--int64-writer-output requires --int64-writer-only")
    if pa.__version__ != PYARROW_VERSION:
        raise ValueError(f"expected PyArrow {PYARROW_VERSION}, got {pa.__version__}")
    if f"moonc v{MOONC_VERSION} " not in checked(["moon", "version", "--all"]):
        raise ValueError(f"expected MoonBit compiler {MOONC_VERSION}")
    targets = (args.target,) if args.target else TARGETS
    if args.list_dictionary_only:
        if args.int64_only or args.int64_external is not None or args.int64_writer_only:
            parser.error("--list-dictionary-only conflicts with Int64 checks")
        for target in targets:
            with TemporaryDirectory(prefix="arrow-list-dictionary-writer-") as temp:
                command = build_probe(Path(temp), target, name="ipc")
                health_check(command)
                verify_list_dictionary_writer(command, target)
                health_check(command)
        raise SystemExit(0)
    if args.int64_writer_only:
        if args.int64_writer_output is not None:
            args.int64_writer_output.mkdir(parents=True, exist_ok=True)
        for target in targets:
            with TemporaryDirectory(prefix="arrow-int64-writer-") as temp:
                command = build_probe(Path(temp), target, name="ipc")
                health_check(command)
                verify_int64_writer(command, target, args.int64_writer_output)
                verify_int64_replacements(command, target, args.int64_writer_output)
                verify_replacements(command)
                verify_deltas(command, target)
                verify_rejections(command)
                health_check(command)
        raise SystemExit(0)
    if args.int64_only or args.int64_external:
        for target in targets:
            with TemporaryDirectory(prefix="arrow-int64-delta-") as temp:
                command = build_probe(Path(temp), target, name="ipc")
                health_check(command)
                if args.int64_only:
                    verify_int64_deltas(command, target)
                    verify_rejections(command)
                if args.int64_external:
                    verify_int64_deltas(command, target, args.int64_external)
    if args.int64_only:
        raise SystemExit(0)
    args.cache.mkdir(parents=True, exist_ok=True)
    corpus = fetch(args.cache.resolve(), "arrow-testing")
    official_inputs = [(case, payload) for case, payload in load_inputs(corpus, load_cases())
                       if case["id"] in OFFICIAL_UNSIGNED]
    if {case["id"] for case, _ in official_inputs} != OFFICIAL_UNSIGNED:
        raise ValueError("missing pinned unsigned dictionary fixture")
    for target in targets:
        verify(target, official_inputs)
