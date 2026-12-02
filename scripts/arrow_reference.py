"""Lossless, positional comparison against the pinned PyArrow IPC reader."""

import ctypes
import math
import re
import struct

import pyarrow as pa
from pyarrow import types as at

from ipc_schema import schema_tables, wire_schema

PYARROW_VERSION = "26.0.1"
LEGACY_ERRORS = {
    "date64-not-whole-days": r"date64\[ms\] -?\d+ does not represent a whole number of days",
    "decimal-outside-precision": r"Decimal value -?\d+ does not fit in precision of decimal(?:32|64|128|256)\(\d+, -?\d+\)",
    "time-end-of-day": r"time(?:32|64)\[(?:s|ms|us|ns)\] \d+ is not within the acceptable range of .+",
}
# PyArrow validates these old C++ interval types but has no Python array wrapper.
LEGACY_INTERVALS = {"month_interval": "=i", "day_time_interval": "=ii"}
FLOAT_LAYOUTS = {16: ("<e", "<H"), 32: ("<f", "<I"), 64: ("<d", "<Q")}


def type_descriptor(data_type):
    if at.is_timestamp(data_type):
        return ["timestamp", data_type.unit, data_type.tz]
    if at.is_duration(data_type):
        return ["duration", data_type.unit]
    if at.is_fixed_size_list(data_type):
        return ["fixed_size_list", data_type.list_size]
    if at.is_fixed_size_binary(data_type):
        return ["fixed_size_binary", data_type.byte_width]
    if at.is_map(data_type):
        return ["map", data_type.keys_sorted]
    if at.is_dictionary(data_type):
        return ["dictionary", type_descriptor(data_type.index_type),
                type_descriptor(data_type.value_type), data_type.ordered]
    if at.is_decimal(data_type):
        return ["decimal", data_type.bit_width, data_type.precision, data_type.scale]
    if at.is_union(data_type):
        return ["union", data_type.mode, list(data_type.type_codes)]
    if isinstance(data_type, pa.BaseExtensionType):
        return ["extension", data_type.extension_name,
                (data_type.__arrow_ext_serialize__().hex()
                 if isinstance(data_type, pa.ExtensionType) else None),
                type_descriptor(data_type.storage_type)]
    # For composite types the child names and types are compared as fields.
    for predicate, name in (
        (at.is_list, "list"),
        (at.is_large_list, "large_list"),
        (at.is_list_view, "list_view"),
        (at.is_large_list_view, "large_list_view"),
        (at.is_struct, "struct"),
        (at.is_run_end_encoded, "run_end_encoded"),
    ):
        if predicate(data_type):
            return name
    return str(data_type)


def field_descriptor(field, wire):
    child_type = field.type
    if at.is_dictionary(child_type):
        child_type = child_type.value_type
    if isinstance(child_type, pa.BaseExtensionType):
        child_type = child_type.storage_type
    return {
        "name": wire["name"],
        "type": type_descriptor(field.type),
        "nullable": field.nullable,
        "metadata": wire["metadata"],
        "children": [field_descriptor(child_type.field(i), child)
                     for i, child in zip(range(child_type.num_fields), wire["children"], strict=True)],
    }


def scalar_value(scalar):
    if not scalar.is_valid and not at.is_union(scalar.type):
        return None
    data_type = scalar.type
    if at.is_union(data_type):
        return [scalar.type_code, scalar_value(scalar.value) if scalar.value is not None else None]
    if isinstance(scalar, (pa.DictionaryScalar, pa.RunEndEncodedScalar, pa.ExtensionScalar)):
        return scalar_value(scalar.value)
    if isinstance(scalar, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar,
                           pa.ListViewScalar, pa.LargeListViewScalar, pa.MapScalar)):
        return [scalar_value(child) for child in scalar.values]
    if at.is_struct(data_type):
        return [scalar_value(scalar[i]) for i in range(data_type.num_fields)]
    if at.is_date(data_type) or at.is_time(data_type) or at.is_timestamp(data_type) or at.is_duration(data_type):
        return str(scalar.value)
    if at.is_integer(data_type) or at.is_decimal(data_type):
        return str(scalar.as_py())
    if at.is_floating(data_type):
        value = scalar.as_py()
        if math.isnan(value):
            return "nan"
        float_format, uint_format = FLOAT_LAYOUTS[data_type.bit_width]
        return str(struct.unpack(uint_format, struct.pack(float_format, value))[0])
    value = scalar.as_py()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, tuple):  # Interval components.
        return list(value)
    if type(value) in (str, bool, int):
        return value
    raise ValueError(f"no canonical representation for {data_type}")


class ArrowArray(ctypes.Structure):
    """The prefix of ArrowArray from the public Arrow C Data Interface."""


ArrowArray._fields_ = [
    ("length", ctypes.c_int64),
    ("null_count", ctypes.c_int64),
    ("offset", ctypes.c_int64),
    ("n_buffers", ctypes.c_int64),
    ("n_children", ctypes.c_int64),
    ("buffers", ctypes.POINTER(ctypes.c_void_p)),
    ("children", ctypes.POINTER(ctypes.POINTER(ArrowArray))),
]
capsule_pointer = ctypes.pythonapi.PyCapsule_GetPointer
capsule_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
capsule_pointer.restype = ctypes.POINTER(ArrowArray)


def legacy_interval_column(batch, index, layout):
    # Keep both capsules alive while reading PyArrow-owned, validated buffers.
    schema_capsule, array_capsule = batch.__arrow_c_array__()
    root = capsule_pointer(array_capsule, b"arrow_array").contents
    if not 0 <= index < root.n_children:
        raise ValueError("missing interval column in the Arrow C Data export")
    array = root.children[index].contents
    if array.n_buffers != 2 or array.length < 0 or array.offset < 0:
        raise ValueError("invalid interval layout in the Arrow C Data export")
    if not array.length:
        return []
    width = struct.calcsize(layout)
    validity, data = array.buffers[0], array.buffers[1]
    if not data:
        raise ValueError("missing interval values buffer")
    end = array.offset + array.length
    bits = ctypes.string_at(validity, (end + 7) // 8) if validity else None
    values = ctypes.string_at(data + array.offset * width, array.length * width)
    return [
        list(value) if bits is None or bits[row // 8] & (1 << (row % 8)) else None
        for row, value in enumerate(struct.iter_unpack(layout, values), start=array.offset)
    ]


def scalar_column_values(column):
    return [scalar_value(value) for value in column]


def column_values(batch, index, column_reader=scalar_column_values):
    layout = LEGACY_INTERVALS.get(str(batch.schema.field(index).type))
    if layout is not None:
        return legacy_interval_column(batch, index, layout)
    return column_reader(batch.column(index))


def validate_legacy_column(column, rule):
    data_type = column.type
    if rule == "date64-not-whole-days" and at.is_date64(data_type):
        column.view(pa.int64()).validate(full=True)
        return True
    if rule == "decimal-outside-precision" and at.is_decimal(data_type):
        column.view(pa.binary(data_type.byte_width)).validate(full=True)
        return True
    if rule == "time-end-of-day" and at.is_time(data_type):
        # These legacy fixtures contain exactly the upper endpoint, 24:00:00.
        # Keep rejecting negatives and values beyond it in the very same column.
        integers = column.view(pa.int32() if at.is_time32(data_type) else pa.int64())
        integers.validate(full=True)
        units = {"s": 1, "ms": 1000, "us": 1000000, "ns": 1000000000}
        end = 86400 * units[data_type.unit]
        return all(value is None or 0 <= value <= end for value in integers.to_pylist())
    return False


def validate_batch(batch, legacy):
    if not legacy:
        batch.validate(full=True)
        return set()
    batch.validate(full=False)
    waived = set()
    for index, column in enumerate(batch.columns):
        try:
            column.validate(full=True)
        except pa.ArrowInvalid as error:
            rule = legacy.get(index)
            if (rule is None or not re.fullmatch(LEGACY_ERRORS[rule], str(error))
                    or not validate_legacy_column(column, rule)):
                raise pa.ArrowInvalid(f"column {index}: {error}") from error
            waived.add(index)
    return waived


def reference(payload, file_format, legacy=None, *, column_reader=scalar_column_values, field_reader=field_descriptor):
    wire = wire_schema(payload, file_format)
    open_ipc = pa.ipc.open_file if file_format == "file" else pa.ipc.open_stream
    with open_ipc(payload) as reader:
        schema = {
            "fields": [field_reader(field, raw)
                       for field, raw in zip(reader.schema, wire["fields"], strict=True)],
            "metadata": wire["metadata"],
        }
        batches = []
        waived = set()
        if file_format == "file":
            source = (reader.get_batch(i) for i in range(reader.num_record_batches))
        else:
            source = reader
        for batch in source:
            waived.update(validate_batch(batch, legacy))
            batches.append({
                "rows": batch.num_rows,
                "columns": [column_values(batch, index, column_reader) for index in range(batch.num_columns)],
            })
    if legacy and waived != set(legacy):
        raise ValueError(f"unused legacy validation columns: {sorted(set(legacy) - waived)}")
    return {"schema": schema, "batches": batches}


def ipc_bytes(schema, batches, file_format):
    sink = pa.BufferOutputStream()
    new_writer = pa.ipc.new_file if file_format == "file" else pa.ipc.new_stream
    with new_writer(sink, schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def smoke_inputs():
    schema = pa.schema([
        pa.field("duplicate", pa.int64(), nullable=False, metadata={b"unit": b"count"}),
        pa.field("duplicate", pa.uint64()),
        pa.field("float32", pa.float32()),
        pa.field("float64", pa.float64()),
        pa.field("null", pa.null()),
        pa.field("timestamp", pa.timestamp("ns", tz="UTC")),
    ], metadata={b"comment": "日本語".encode()})
    batch = pa.RecordBatch.from_arrays([
        pa.array([-(2**63), 2**63 - 1, 2**53 + 1], type=pa.int64()),
        pa.array([0, 2**64 - 1, None], type=pa.uint64()),
        pa.array([float("nan"), -0.0, 0.0], type=pa.float32()),
        pa.array([float("nan"), -0.0, 0.0], type=pa.float64()),
        pa.nulls(3),
        pa.array([2**63 - 1, -2**63 + 1, None], type=pa.timestamp("ns", tz="UTC")),
    ], schema=schema)
    for file_format in ("file", "stream"):
        for name, batches in (("no-batches", []), ("empty-and-populated", [batch.slice(0, 0), batch])):
            payload = ipc_bytes(schema, batches, file_format)
            yield {
                "id": f"smoke/{file_format}/{name}",
                "format": file_format,
                "expectation": "compare",
            }, payload, reference(payload, file_format)
        for name, make_payload in (("map-names", map_smoke_payload),
                                   ("ordered-metadata", metadata_smoke_payload)):
            payload = make_payload(file_format)
            yield {
                "id": f"smoke/{file_format}/{name}",
                "format": file_format,
                "expectation": "compare",
            }, payload, reference(payload, file_format)


def map_smoke_payload(file_format):
    map_type = pa.map_(pa.field("map_key", pa.int32(), nullable=False),
                       pa.field("map_value", pa.string()))
    schema = pa.schema([pa.field("map", map_type), pa.field("plain", pa.int32())])
    batch = pa.RecordBatch.from_arrays([
        pa.array([[(1, "x")], None], type=map_type),
        pa.array([1, 2], type=pa.int32()),
    ], schema=schema)
    payload = ipc_bytes(schema, [batch], file_format)
    # PyArrow always emits "entries". The equal-length replacement preserves IPC offsets.
    return payload.replace(b"entries\x00", b"members\x00")


def metadata_smoke_payload(file_format):
    metadata = pa.KeyValueMetadata([(b"dup", b"first"), (b"dup", b""), (b"", b"empty-key")])
    schema = pa.schema([pa.field("field", pa.int32(), metadata=metadata)], metadata=metadata)
    return ipc_bytes(schema, [], file_format)


def missing_metadata_smoke(file_format):
    schema = pa.schema([pa.field("field", pa.int32())], metadata={b"missing": b""})
    original = ipc_bytes(schema, [], file_format)
    expected = reference(original, file_format)
    expected["schema"]["metadata"][0][1] = None

    # This schema has a single KeyValue table. Clear its value's vtable slot.
    payload = bytearray(original)
    for buf, schema in schema_tables(payload, file_format):
        pair, = buf.vector(schema, 2)
        vtable = pair - buf.unpack("<i", pair)
        struct.pack_into("<H", buf.data, vtable + 6, 0)
    return bytes(payload), expected
