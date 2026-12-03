///|
priv struct BatchDecoder {
  frame : Frame
  nodes : Vector
  buffers : Vector
  compression : CompressionCodec?
  variadic : Vector
  dictionaries : Map[Int64, @arrow.ArrayData]
  mut node_index : Int32
  mut buffer_index : Int32
  mut variadic_index : Int32
  mut values_left : Int64
}

///|
fn BatchDecoder::buffer(
  self : BatchDecoder,
) -> @arrow.BufferView raise @arrow.ArrowError {
  let bytes = batch_buffer(self.frame.body, self.buffers, self.buffer_index)
  self.buffer_index += 1
  match self.compression {
    Some(codec) => decompress_buffer(codec, bytes)
    None => bytes
  }
}

///|
fn BatchDecoder::variadic_count(
  self : BatchDecoder,
) -> Int32 raise @arrow.ArrowError {
  let position = self.variadic.position(self.variadic_index)
  self.variadic_index += 1
  bounded(
    signed(self.variadic.data, position, 8),
    self.buffers.count - self.buffer_index,
  )
}

///|
fn data_buffer_count(kind : @arrow.DataType) -> Int32 {
  match kind {
    Null | Struct(_) | FixedSizeList(_, _) | RunEndEncoded(_, _) => 0
    Binary
    | Utf8
    | LargeBinary
    | LargeUtf8
    | ListView(_)
    | LargeListView(_)
    | Union(Dense, _, _) => 2
    _ => 1
  }
}

///|
fn empty_array(
  kind : @arrow.DataType,
  empty : @arrow.BufferView,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let buffers = ReadOnlyArray::makei(data_buffer_count(kind), _ => empty)
  let children = kind
    .children()
    .map(field => empty_array(field.data_type, empty))
  @arrow.ArrayData::new(kind, 0L, buffers~, children~)
}

///|
fn BatchDecoder::validity(
  self : BatchDecoder,
  kind : @arrow.DataType,
  length : Int64,
  null_count : Int64,
) -> @arrow.Bitmap? raise @arrow.ArrowError {
  match kind {
    Null => {
      if null_count != length {
        raise @arrow.Invalid("IPC Null array count differs from length")
      }
      return None
    }
    RunEndEncoded(_, _) | Union(_, _, _) => {
      if self.frame.version == 3L && kind is Union(_, _, _) {
        let legacy = self.buffer()
        if null_count != 0L || legacy.length != 0 {
          raise @arrow.Unsupported("V4 IPC Union with a validity bitmap")
        }
      } else if null_count != 0L {
        raise @arrow.Invalid("unexpected null count for an IPC encoded array")
      }
      return None
    }
    _ => ()
  }
  let bytes = self.buffer()
  if bytes.length == 0 {
    if null_count != 0L {
      raise @arrow.Invalid("missing IPC validity bitmap")
    }
    return None
  }
  let bits = @arrow.Bitmap::new(bytes, length)
  let mut observed = 0L
  for i in 0L..<length {
    if bits.get(i) != Some(true) {
      observed += 1L
    }
  }
  if observed != null_count {
    raise @arrow.Invalid("IPC null count differs from validity bitmap")
  }
  Some(bits)
}

///|
fn BatchDecoder::column(
  self : BatchDecoder,
  field : IpcField,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let pos = self.nodes.position(self.node_index)
  self.node_index += 1
  let length = signed(self.nodes.data, pos, 8)
  let null_count = signed(self.nodes.data, pos + 8, 8)
  if length < 0L || null_count < 0L || null_count > length {
    raise @arrow.Invalid("invalid IPC field node length or null count")
  }
  if length > self.values_left {
    raise @arrow.LimitExceeded("IPC batch value limit")
  }
  self.values_left -= length
  let kind = field.field.data_type
  let validity = self.validity(kind, length, null_count)
  let start = data_buffer_count(kind)
  let count = if kind is (Utf8View | BinaryView) {
    let extra = self.variadic_count()
    if extra >= self.buffers.count - self.buffer_index {
      raise @arrow.Invalid("missing IPC variadic buffers")
    }
    start + extra
  } else {
    start
  }
  let buffers = ReadOnlyArray::makei(count, _ => self.buffer())
  let children = field.children.map(child => self.column(child))
  let dictionary = match field.dictionary_id {
    None => None
    Some(id) =>
      match self.dictionaries.get(id) {
        Some(values) => Some(values)
        None if null_count == length && kind is Dictionary(_, values, _) =>
          // There are no indices to resolve. Do not populate the dictionary
          // map: a later DictionaryBatch is the first actual definition.
          Some(empty_array(values, self.frame.body.slice(0, 0)))
        None => raise @arrow.Invalid("missing IPC dictionary batch")
      }
  }
  @arrow.ArrayData::new(
    kind,
    length,
    buffers~,
    children~,
    validity?,
    dictionary?,
  )
}

///|
fn decode_columns(
  frame : Frame,
  batch : Table,
  fields : ReadOnlyArray[IpcField],
  dictionaries : Map[Int64, @arrow.ArrayData],
  limits : ReadLimits,
) -> (Int64, ReadOnlyArray[@arrow.ArrayData]) raise @arrow.ArrowError {
  let compression = batch_compression(batch)
  let rows = batch.number(0, 8, 0L)
  if rows < 0L {
    raise @arrow.Invalid("negative IPC batch row count")
  }
  if rows > limits.max_rows {
    raise @arrow.LimitExceeded("IPC batch row limit")
  }
  let buffers = batch.vector(2, 16, limits.max_metadata_bytes / 16)
  if compression is Some(_) {
    check_compressed_body(frame.body, buffers, limits.max_body_bytes)
  }
  let decoder = {
    frame,
    dictionaries,
    nodes: batch.vector(1, 16, limits.max_fields),
    buffers,
    compression,
    variadic: batch.vector(4, 8, limits.max_fields),
    node_index: 0,
    buffer_index: 0,
    variadic_index: 0,
    values_left: limits.max_values_per_batch,
  }
  let columns = fields.map(field => decoder.column(field))
  if decoder.node_index != decoder.nodes.count ||
    decoder.buffer_index != decoder.buffers.count ||
    decoder.variadic_index != decoder.variadic.count {
    raise @arrow.Invalid("unused IPC batch layout entries")
  }
  (rows, columns)
}

///|
fn record_batch(
  frame : Frame,
  layout : IpcSchema,
  dictionaries : Map[Int64, @arrow.ArrayData],
  limits : ReadLimits,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let (rows, columns) = decode_columns(
    frame,
    frame.header,
    layout.fields,
    dictionaries,
    limits,
  )
  @arrow.RecordBatch::new(layout.schema, columns, num_rows=rows)
}

///|
fn dictionary_batch(
  frame : Frame,
  layout : IpcSchema,
  dictionaries : Map[Int64, @arrow.ArrayData],
  limits : ReadLimits,
  allow_replacement : Bool,
) -> Unit raise @arrow.ArrowError {
  let header = frame.header
  let id = header.number(0, 8, 0L)
  guard layout.dictionaries.get(id) is Some(field) else {
    raise @arrow.Invalid("unknown IPC dictionary id")
  }
  if header.flag(2) {
    raise @arrow.Unsupported("IPC dictionary delta")
  }
  if !allow_replacement && dictionaries.get(id) is Some(_) {
    raise @arrow.Invalid("IPC File contains replacement dictionaries")
  }
  dictionaries.set(
    id,
    dictionary_values(
      frame,
      header.required_table(1),
      field,
      dictionaries,
      limits,
    ),
  )
}

///|
fn dictionary_values(
  frame : Frame,
  batch : Table,
  field : IpcField,
  dictionaries : Map[Int64, @arrow.ArrayData],
  limits : ReadLimits,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let (rows, columns) = decode_columns(
    frame,
    batch,
    [field],
    dictionaries,
    limits,
  )
  if columns[0].length != rows {
    raise @arrow.Invalid("IPC dictionary length differs from its batch")
  }
  columns[0]
}
