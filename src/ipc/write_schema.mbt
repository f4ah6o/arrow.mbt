///|
fn write_integer_layout(kind : @arrow.IntegerType) -> (Int32, Bool) {
  match kind {
    Int8 => (1, true)
    Int16 => (2, true)
    Int32 => (4, true)
    Int64 => (8, true)
    UInt8 => (1, false)
    UInt16 => (2, false)
    UInt32 => (4, false)
    UInt64 => (8, false)
  }
}

///|
fn write_type_tag(kind : @arrow.DataType) -> Int64 raise @arrow.ArrowError {
  match kind {
    Null => 1L
    Integer(_) => 2L
    Binary => 4L
    Utf8 => 5L
    Boolean => 6L
    LargeBinary => 19L
    LargeUtf8 => 20L
    _ => raise @arrow.Unsupported("IPC Stream writer type")
  }
}

///|
fn WireBytes::write_metadata(
  self : WireBytes,
  entries : ReadOnlyArray[@arrow.KeyValue],
  limit : Int32,
) -> Int32 raise @arrow.ArrowError {
  if entries.length() > limit {
    raise @arrow.LimitExceeded("IPC writer metadata entry limit")
  }
  let vector = self.vector(entries.length(), 4, 4)
  for index, entry in entries {
    guard entry.value is Some(bytes) else {
      raise @arrow.Unsupported("IPC Stream writer requires metadata values")
    }
    let table = self.table([4, 4])
    self.link(vector + 4 + 4 * index, table.pos)
    let key = self.string(entry.key)
    self.link(table.slots[0], key)
    let value = self.string(bytes)
    self.link(table.slots[1], value)
  }
  vector
}

///|
fn WireBytes::write_schema(
  self : WireBytes,
  schema : @arrow.Schema,
  limits : ReadLimits,
) -> Int32 raise @arrow.ArrowError {
  if schema.fields.length() > limits.max_fields {
    raise @arrow.LimitExceeded("IPC writer field limit")
  }
  let table = self.table([0, 4, if schema.metadata.is_empty() { 0 } else { 4 }])
  let fields = self.vector(schema.fields.length(), 4, 4)
  self.link(table.slots[1], fields)
  if !schema.metadata.is_empty() {
    let metadata = self.write_metadata(schema.metadata, limits.max_fields)
    self.link(table.slots[2], metadata)
  }
  for index, field in schema.fields {
    let kind = field.data_type
    let tag = write_type_tag(kind)
    let item = self.table([
      4,
      1,
      1,
      4,
      0,
      0,
      if field.metadata.is_empty() {
        0
      } else {
        4
      },
    ])
    self.link(fields + 4 + 4 * index, item.pos)
    self.put(item.slots[1], 1, if field.nullable { 1L } else { 0L })
    self.put(item.slots[2], 1, tag)
    let name = self.string(@utf8.encode(field.name[:]))
    self.link(item.slots[0], name)
    let kind_table = match kind {
      Integer(int_kind) => {
        let (width, signed) = write_integer_layout(int_kind)
        let info = self.table([4, 1])
        self.put(info.slots[0], 4, (width * 8).to_int64())
        self.put(info.slots[1], 1, if signed { 1L } else { 0L })
        info
      }
      _ => self.table([])
    }
    self.link(item.slots[3], kind_table.pos)
    if !field.metadata.is_empty() {
      let metadata = self.write_metadata(field.metadata, limits.max_fields)
      self.link(item.slots[6], metadata)
    }
  }
  table.pos
}
