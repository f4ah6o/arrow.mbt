"""Read the wire schema names and custom metadata that PyArrow projects away."""

import struct


class SchemaBuffer:
    # Slot numbers below follow Arrow's Schema.fbs, Message.fbs and File.fbs.
    def __init__(self, data):
        self.data = data

    def checked_range(self, start, size):
        if start < 0 or size < 0 or start + size > len(self.data):
            raise ValueError("IPC schema offset outside its FlatBuffer")

    def unpack(self, fmt, offset):
        self.checked_range(offset, struct.calcsize(fmt))
        return struct.unpack_from(fmt, self.data, offset)[0]

    def root(self):
        return self.follow(0)

    def follow(self, offset):
        distance = self.unpack("<I", offset)
        if distance < 4:
            raise ValueError("invalid IPC schema reference")
        target = offset + distance
        self.checked_range(target, 4)
        return target

    def slot(self, table, number, width=1):
        distance = self.unpack("<i", table)
        if not distance:
            raise ValueError("missing IPC schema vtable")
        vtable = table - distance
        size = self.unpack("<H", vtable)
        self.checked_range(vtable, size)
        if size < 4 or size % 2:
            raise ValueError("invalid IPC schema vtable size")
        if 4 + 2 * number >= size:
            return None
        entry = vtable + 4 + 2 * number
        offset = self.unpack("<H", entry)
        if not offset:
            return None
        object_size = self.unpack("<H", vtable + 2)
        self.checked_range(table, object_size)
        if offset < 4 or offset + width > object_size:
            raise ValueError("invalid IPC schema table slot")
        return table + offset

    def ref(self, table, slot):
        offset = self.slot(table, slot, width=4)
        return None if offset is None else self.follow(offset)

    def string(self, table, slot):
        offset = self.ref(table, slot)
        if offset is None:
            return None
        length = self.unpack("<I", offset)
        start = offset + 4
        self.checked_range(start, length + 1)
        if self.data[start + length] != 0:
            raise ValueError("unterminated IPC schema string")
        return bytes(self.data[start:start + length])

    def vector(self, table, slot):
        offset = self.ref(table, slot)
        if offset is None:
            return ()
        count = self.unpack("<I", offset)
        start = offset + 4
        self.checked_range(start, count * 4)
        return (self.follow(start + 4 * i) for i in range(count))

    def metadata(self, table, slot):
        entries = []
        for pair in self.vector(table, slot):
            key = self.string(pair, 0)
            value = self.string(pair, 1)
            if key is None:
                raise ValueError("IPC custom metadata is missing a key")
            entries.append([key.hex(), value.hex() if value is not None else None])
        return entries

    def field(self, table, depth=0):
        if depth >= 64:
            raise ValueError("IPC schema exceeds the metadata reader's nesting limit")
        name = self.string(table, 0)
        return {
            "name": "" if name is None else name.decode("utf-8"),
            "metadata": self.metadata(table, 6),
            "children": [self.field(child, depth + 1) for child in self.vector(table, 5)],
        }


def stream_schema_table(payload):
    if len(payload) < 4:
        raise ValueError("truncated Arrow stream prefix")
    prefix = 8 if payload[:4] == b"\xff" * 4 else 4
    if len(payload) < prefix:
        raise ValueError("truncated Arrow stream continuation marker")
    size = struct.unpack_from("<i", payload, prefix - 4)[0]
    if not 0 < size <= len(payload) - prefix:
        raise ValueError("invalid Arrow stream schema size")
    buf = SchemaBuffer(payload[prefix:prefix + size])
    root = buf.root()
    tag = buf.slot(root, 1)  # Message.header_type
    if tag is None or buf.unpack("<B", tag) != 1:  # MessageHeader.Schema
        raise ValueError("first Arrow stream message is not a schema")
    table = buf.ref(root, 2)  # Message.header
    if table is None:
        raise ValueError("missing IPC schema table")
    return buf, table


def schema_tables(payload, file_format):
    data = memoryview(payload)
    if file_format == "stream":
        return [stream_schema_table(data)]
    if file_format != "file":
        raise ValueError(f"unknown IPC format: {file_format}")
    end = len(payload) - 10
    if end < 8 or data[:6] != b"ARROW1" or data[-6:] != b"ARROW1":
        raise ValueError("invalid Arrow file envelope")
    size = struct.unpack_from("<i", data, end)[0]
    if not 0 < size <= end - 8:
        raise ValueError("invalid Arrow file footer size")
    start = end - size
    footer = SchemaBuffer(data[start:end])
    table = footer.ref(footer.root(), 1)  # Footer.schema
    if table is None:
        raise ValueError("missing IPC schema table")
    return [(footer, table), stream_schema_table(data[8:start])]


def wire_schema(payload, file_format):
    schemas = [
        {"metadata": buf.metadata(table, 2),
         "fields": [buf.field(field) for field in buf.vector(table, 1)]}
        for buf, table in schema_tables(payload, file_format)
    ]
    if any(schema != schemas[0] for schema in schemas[1:]):
        raise ValueError("Arrow file schema names or metadata differ between header and footer")
    return schemas[0]
