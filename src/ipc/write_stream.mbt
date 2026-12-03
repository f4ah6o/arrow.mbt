///|
priv struct WriteBatch {
  body : WireBytes
  nodes : Array[(Int64, Int64)]
  buffers : Array[(Int64, Int64)]
}

///|
fn WriteBatch::body_buffer(
  self : WriteBatch,
  data : BytesView,
) -> Unit raise @arrow.ArrowError {
  let offset = self.body.bytes.length().to_int64()
  self.body.append(data)
  self.buffers.push((offset, data.length().to_int64()))
  self.body.align(8)
}

///|
fn WriteBatch::bitmap(
  self : WriteBatch,
  bits : @arrow.Bitmap?,
  start : Int64,
  length : Int64,
  validity : Bool,
) -> Int64 raise @arrow.ArrowError {
  let offset = self.body.bytes.length()
  let mut unset = 0L
  match bits {
    None => ()
    Some(bits) => {
      if validity {
        for i in 0L..<length {
          if bits.get(start + i) != Some(true) {
            unset += 1L
          }
        }
      }
      if !validity || unset != 0L {
        let size = ((length + 7L) / 8L).to_int()
        ignore(self.body.reserve(size))
        for i in 0L..<length {
          if bits.get(start + i) == Some(true) {
            let pos = offset + (i / 8L).to_int()
            self.body.bytes[pos] = self.body.bytes[pos] |
              (1 << (i % 8L).to_int()).to_byte()
          }
        }
      }
    }
  }
  self.buffers.push(
    (offset.to_int64(), (self.body.bytes.length() - offset).to_int64()),
  )
  self.body.align(8)
  unset
}

///|
fn WriteBatch::variable(
  self : WriteBatch,
  column : @arrow.ArrayData,
  width : Int32,
) -> Unit raise @arrow.ArrowError {
  let offsets = column.buffers[0]
  let data = column.buffers[1]
  let start = self.body.bytes.length()
  self.body.number(width, 0L)
  if column.length == 0L {
    self.buffers.push((start.to_int64(), width.to_int64()))
    self.body.align(8)
    self.body_buffer(b""[:])
    return
  }
  let byte_offset = column.offset * width.to_int64()
  let first = signed(offsets, byte_offset.to_int(), width)
  let mut last = first
  for index in 1L..<=column.length {
    last = signed(
      offsets,
      (byte_offset + index * width.to_int64()).to_int(),
      width,
    )
    self.body.number(width, last - first)
  }
  self.buffers.push(
    (start.to_int64(), (self.body.bytes.length() - start).to_int64()),
  )
  self.body.align(8)
  self.body_buffer(
    data.slice(first.to_int(), (last - first).to_int()).as_bytes_view(),
  )
}

///|
fn write_fixed_width(kind : @arrow.DataType) -> Int32 raise @arrow.ArrowError {
  match kind {
    Integer(kind) | Dictionary(kind, Utf8, _) => write_integer_layout(kind).0
    FloatingPoint(Half) => 2
    FloatingPoint(Single) | Date32 | Time32(_) | Interval(YearMonth) => 4
    FloatingPoint(Double)
    | Date64
    | Time64(_)
    | Timestamp(_, _)
    | Duration(_)
    | Interval(DayTime) => 8
    Interval(MonthDayNano) => 16
    Decimal(width, _, _) => write_decimal_width(width)
    FixedSizeBinary(width) => width
    _ => raise @arrow.Unsupported("IPC writer type")
  }
}

///|
fn WriteBatch::column(
  self : WriteBatch,
  column : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  let kind = column.data_type
  let length = column.length
  if kind is Null {
    self.nodes.push((length, length))
    return
  }
  let nulls = self.bitmap(column.validity, column.offset, length, true)
  self.nodes.push((length, nulls))
  match kind {
    Boolean => {
      let bits = @arrow.Bitmap::new(column.buffers[0], column.offset + length)
      ignore(self.bitmap(Some(bits), column.offset, length, false))
    }
    Binary | Utf8 => self.variable(column, 4)
    LargeBinary | LargeUtf8 => self.variable(column, 8)
    _ => {
      let width = write_fixed_width(kind)
      let data = column.buffers[0].slice(
        (column.offset * width.to_int64()).to_int(),
        (length * width.to_int64()).to_int(),
      )
      self.body_buffer(data.as_bytes_view())
    }
  }
}

///|
fn WireBytes::write_record_batch(
  self : WireBytes,
  batch : WriteBatch,
  rows : Int64,
) -> Int32 raise @arrow.ArrowError {
  let table = self.table([8, 4, 4])
  self.put(table.slots[0], 8, rows)
  let nodes = self.vector(batch.nodes.length(), 16, 8)
  self.link(table.slots[1], nodes)
  for index, node in batch.nodes {
    let (length, nulls) = node
    let pos = nodes + 4 + 16 * index
    self.put(pos, 8, length)
    self.put(pos + 8, 8, nulls)
  }
  let buffers = self.vector(batch.buffers.length(), 16, 8)
  self.link(table.slots[2], buffers)
  for index, buffer in batch.buffers {
    let (offset, length) = buffer
    let pos = buffers + 4 + 16 * index
    self.put(pos, 8, offset)
    self.put(pos + 8, 8, length)
  }
  table.pos
}

///|
fn WireBytes::write_message(
  self : WireBytes,
  tag : Int64,
  body_length : Int64,
) -> WriteTable raise @arrow.ArrowError {
  ignore(self.reserve(4))
  let table = self.table([2, 1, 4, 8])
  self.link(0, table.pos)
  self.put(table.slots[0], 2, 4L) // V5
  self.put(table.slots[1], 1, tag)
  self.put(table.slots[3], 8, body_length)
  table
}

///|
fn WireBytes::write_frame(
  self : WireBytes,
  metadata : WireBytes,
) -> Unit raise @arrow.ArrowError {
  metadata.align(8)
  self.number(4, -1L)
  self.number(4, metadata.bytes.length().to_int64())
  self.append_wire(metadata)
}

///|
priv struct WrittenBlock {
  offset : Int64
  metadata_size : Int64
  body_size : Int64
}

///|
priv struct WrittenBlocks {
  dictionaries : Array[WrittenBlock]
  records : Array[WrittenBlock]
}

///|
fn WireBytes::write_batch_frame(
  output : WireBytes,
  columns : ReadOnlyArray[@arrow.ArrayData],
  rows : Int64,
  limits : ReadLimits,
  dictionary_id? : Int64,
) -> WrittenBlock raise @arrow.ArrowError {
  let data = {
    body: WireBytes::new(output.limit - output.bytes.length()),
    nodes: [],
    buffers: [],
  }
  for column in columns {
    data.column(column)
  }
  let metadata = WireBytes::new(limits.max_metadata_bytes)
  let body_size = data.body.bytes.length().to_int64()
  let tag = if dictionary_id is Some(_) { 2L } else { 3L }
  let message = metadata.write_message(tag, body_size)
  if dictionary_id is Some(id) {
    let dictionary = metadata.table([8, 4]) // isDelta defaults to false.
    metadata.link(message.slots[2], dictionary.pos)
    metadata.put(dictionary.slots[0], 8, id)
    let encoded = metadata.write_record_batch(data, rows)
    metadata.link(dictionary.slots[1], encoded)
  } else {
    let encoded = metadata.write_record_batch(data, rows)
    metadata.link(message.slots[2], encoded)
  }
  let offset = output.bytes.length().to_int64()
  output.write_frame(metadata)
  let metadata_size = output.bytes.length().to_int64() - offset
  output.append_wire(data.body)
  { offset, metadata_size, body_size, }
}

///|
fn same_dictionary(
  left : @arrow.ArrayData,
  right : @arrow.ArrayData,
) -> Bool raise @arrow.ArrowError {
  if left.length != right.length {
    return false
  }
  // Compare UTF-8 bytes in logical order, ignoring backing offsets and
  // bytes hidden by nulls. None is distinct from a valid empty string.
  let left = @arrow.BinaryArray::new(left)
  let right = @arrow.BinaryArray::new(right)
  for index in 0L..<left.data.length {
    let lhs = left.get(index).map(view => view.as_bytes_view())
    let rhs = right.get(index).map(view => view.as_bytes_view())
    if lhs != rhs {
      return false
    }
  }
  true
}

///|
fn WireBytes::write_batches(
  output : WireBytes,
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  limits : ReadLimits,
  allow_replacement~ : Bool,
) -> WrittenBlocks raise @arrow.ArrowError {
  let dictionary_fields = []
  if !batches.is_empty() {
    for index, field in schema.fields {
      if field.data_type is Dictionary(_, Utf8, _) {
        dictionary_fields.push(index)
      }
    }
  }
  let schema_and_records = 1L + batches.length().to_int64()
  let message_limit = limits.max_messages.to_int64()
  if schema_and_records + dictionary_fields.length().to_int64() > message_limit {
    raise @arrow.LimitExceeded("IPC writer message limit")
  }
  let schema_message = WireBytes::new(limits.max_metadata_bytes)
  let message = schema_message.write_message(1L, 0L)
  let encoded_schema = schema_message.write_schema(schema, limits)
  schema_message.link(message.slots[2], encoded_schema)
  output.write_frame(schema_message)
  let dictionaries = []
  let records = []
  let active : Map[Int32, @arrow.ArrayData] = Map(
    [],
    capacity=dictionary_fields.length(),
  )
  for batch in batches {
    if batch.schema != schema {
      raise @arrow.Invalid("IPC writer batch schema differs from its container")
    }
    let rows = batch.num_rows
    if rows > limits.max_rows ||
      rows * batch.columns.length().to_int64() > limits.max_values_per_batch {
      raise @arrow.LimitExceeded("IPC writer batch row or value limit")
    }
    batch.validate_full()
    for index in dictionary_fields {
      let values = batch.columns[index].dictionary.unwrap()
      if active.get(index) is Some(previous) {
        if same_dictionary(previous, values) {
          continue
        }
        if !allow_replacement {
          raise @arrow.Unsupported(
            "IPC writer requires stable dictionaries across batches",
          )
        }
      }
      if schema_and_records + dictionaries.length().to_int64() >= message_limit {
        raise @arrow.LimitExceeded("IPC writer message limit")
      }
      if values.length > limits.max_rows ||
        values.length > limits.max_values_per_batch {
        raise @arrow.LimitExceeded("IPC writer dictionary row or value limit")
      }
      dictionaries.push(
        output.write_batch_frame(
          [values],
          values.length,
          limits,
          dictionary_id=index.to_int64(),
        ),
      )
      active[index] = values
    }
    records.push(output.write_batch_frame(batch.columns, rows, limits))
  }
  { dictionaries, records, }
}

///|
fn WireBytes::write_eos(self : WireBytes) -> Unit raise @arrow.ArrowError {
  self.number(4, -1L)
  self.number(4, 0L)
}

///|
fn new_ipc_output() -> WireBytes {
  WireBytes::new(64 * 1024 * 1024)
}

///|
/// Encodes non-compressed IPC V5 Stream bytes from ordered record batches.
/// Supports Null, Boolean, numeric, temporal, binary and UTF-8 scalar columns,
/// excluding BinaryView and Utf8View.
/// Top-level Utf8 dictionary columns retain their index type and ordering.
/// A change to a field's dictionary emits a full replacement before the
/// dependent record batch.
/// Schema and field metadata require explicit values; empty values are valid.
/// The stream is limited to 64 MiB and the default reader's schema/batch limits.
pub fn write_stream(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
) -> Bytes raise @arrow.ArrowError {
  let output = new_ipc_output()
  ignore(
    output.write_batches(
      schema,
      batches,
      ReadLimits::default(),
      allow_replacement=true,
    ),
  )
  output.write_eos()
  Bytes::from_array(output.bytes[:])
}
