///|
/// Schema and decoded batches from an IPC input.
pub struct IpcData {
  schema : @arrow.Schema
  batches : ReadOnlyArray[@arrow.RecordBatch]
}

///|
/// Sequential reader for a complete IPC stream buffer.
pub struct StreamReader {
  schema : @arrow.Schema
  priv input : @arrow.BufferView
  priv layout : IpcSchema
  priv limits : ReadLimits
  priv dictionaries : Map[Int64, @arrow.ArrayData]
  priv mut dictionary_copy_bytes_left : Int64
  priv mut offset : Int32
  priv mut messages : Int32
}

///|
pub fn StreamReader::new(
  input : @arrow.BufferView,
  limits~ : ReadLimits = ReadLimits::default(),
) -> StreamReader raise @arrow.ArrowError {
  limits.check()
  if limits.max_messages == 0 {
    raise @arrow.LimitExceeded("IPC message limit")
  }
  guard frame_at(input, 0, limits) is Some(frame) && frame.kind == 1L else {
    raise @arrow.Invalid("IPC stream must start with a schema")
  }
  let layout = schema_from_table(frame.header, limits)
  {
    schema: layout.schema,
    input,
    layout,
    limits,
    dictionaries: Map([]),
    dictionary_copy_bytes_left: limits.max_body_bytes.to_int64(),
    offset: frame.next,
    messages: 1,
  }
}

///|
pub fn StreamReader::next(
  self : StreamReader,
) -> @arrow.RecordBatch? raise @arrow.ArrowError {
  while self.offset < self.input.length {
    guard frame_at(self.input, self.offset, self.limits) is Some(frame) else {
      self.offset = self.input.length
      return None
    }
    if self.messages >= self.limits.max_messages {
      raise @arrow.LimitExceeded("IPC message limit")
    }
    let batch = match frame.kind {
      2L => {
        if frame.header.flag(2) {
          self.dictionary_copy_bytes_left = append_dictionary(
            frame,
            self.layout,
            self.dictionaries,
            self.limits,
            self.dictionary_copy_bytes_left,
            "IPC stream dictionary delta copy limit",
            allow_nested=true,
          )
        } else {
          dictionary_batch(
            frame,
            self.layout,
            self.dictionaries,
            self.limits,
            true,
          )
        }
        None
      }
      3L =>
        Some(record_batch(frame, self.layout, self.dictionaries, self.limits))
      1L => raise @arrow.Invalid("unexpected second IPC stream schema")
      _ => raise @arrow.Unsupported("IPC message header type")
    }
    self.offset = frame.next
    self.messages += 1
    if batch is Some(_) {
      return batch
    }
  }
  None
}

///|
pub fn read_stream(
  input : Bytes,
  limits~ : ReadLimits = ReadLimits::default(),
) -> IpcData raise @arrow.ArrowError {
  let reader = StreamReader::new(@arrow.Buffer::new(input).view(), limits~)
  let batches = []
  while reader.next() is Some(batch) {
    batches.push(batch)
  }
  { schema: reader.schema, batches: ReadOnlyArray::from_array(batches[:]), }
}

///|
priv struct Block {
  offset : Int32
  metadata_size : Int32
  body_size : Int32
  kind : Int64
  index : Int32
}

///|
fn file_blocks(
  footer : Table,
  slot : Int32,
  kind : Int64,
  limit : Int32,
  file_end : Int32,
) -> Array[Block] raise @arrow.ArrowError {
  let blocks = footer.vector(slot, 24, limit)
  Array::makei(blocks.count, index => {
    let position = blocks.position(index)
    let offset = bounded(signed(footer.data, position, 8), file_end)
    let metadata_size = bounded(
      signed(footer.data, position + 8, 4),
      file_end - offset,
    )
    let body_size = bounded(
      signed(footer.data, position + 16, 8),
      file_end - offset - metadata_size,
    )
    { offset, metadata_size, body_size, kind, index, }
  })
}

///|
/// File reader with a footer index. Uncompressed buffers can borrow input bytes.
/// All batches use the final dictionaries assembled in footer vector order.
pub struct FileReader {
  schema : @arrow.Schema
  metadata : ReadOnlyArray[@arrow.KeyValue]
  priv layout : IpcSchema
  priv limits : ReadLimits
  priv dictionaries : Map[Int64, @arrow.ArrayData]
  priv batches : ReadOnlyArray[Frame]
}

///|
pub fn FileReader::new(
  input : @arrow.BufferView,
  limits~ : ReadLimits = ReadLimits::default(),
) -> FileReader raise @arrow.ArrowError {
  limits.check()
  let length = input.length
  if length < 18 ||
    input.slice(0, 6).as_bytes_view() != b"ARROW1"[:] ||
    input.slice(length - 6, 6).as_bytes_view() != b"ARROW1"[:] {
    raise @arrow.Invalid("invalid IPC File magic or length")
  }
  let footer_size = bounded(signed(input, length - 10, 4), length - 18)
  if footer_size > limits.max_metadata_bytes {
    raise @arrow.LimitExceeded("IPC footer size")
  }
  let end = length - 10 - footer_size
  let footer = Table::root(input.slice(end, footer_size))
  let version = footer.number(0, 2, 0L)
  check_version(version)
  let layout = schema_from_table(footer.required_table(1), limits)
  let metadata = metadata(footer, 4, limits.max_fields)
  let body = input.slice(0, end)
  guard frame_at(body, 8, limits) is Some(first) && first.kind == 1L else {
    raise @arrow.Invalid("IPC File must start with a schema")
  }
  let header = schema_from_table(first.header, limits)
  if first.version > version ||
    header.schema != layout.schema ||
    header.fields != layout.fields {
    raise @arrow.Invalid("IPC File header and footer schemas differ")
  }

  let blocks = file_blocks(footer, 2, 2L, limits.max_messages, end)
  let batch_blocks = file_blocks(footer, 3, 3L, limits.max_messages, end)
  if blocks.length().to_int64() + batch_blocks.length().to_int64() + 1L >
    limits.max_messages.to_int64() {
    raise @arrow.LimitExceeded("IPC File message limit")
  }
  let dictionary_frames : Array[Frame?] = Array::make(blocks.length(), None)
  for block in batch_blocks {
    blocks.push(block)
  }
  blocks.sort_by((a, b) => a.offset.compare(b.offset))
  let indexed : Array[Frame?] = Array::make(batch_blocks.length(), None)
  let mut expected = first.next
  for block in blocks {
    if block.offset != expected {
      raise @arrow.Invalid(
        "unordered, overlapping, or unindexed IPC File block",
      )
    }
    guard frame_at(body, block.offset, limits) is Some(frame) else {
      raise @arrow.Invalid("IPC File block points to EOS")
    }
    if frame.kind != block.kind ||
      frame.metadata_size != block.metadata_size ||
      frame.body.length != block.body_size ||
      frame.version > version {
      raise @arrow.Invalid("IPC File block disagrees with its frame")
    }
    if block.kind == 2L {
      dictionary_frames[block.index] = Some(frame)
    } else {
      indexed[block.index] = Some(frame)
    }
    expected = frame.next
  }
  if frame_at(body, expected, limits) is Some(_) {
    raise @arrow.Invalid("unindexed IPC File message")
  }
  // The footer vector determines dictionary update order independently of
  // physical frame placement. Apply every update before decoding any batch.
  let dictionaries = Map([])
  let mut dictionary_copy_bytes_left = limits.max_body_bytes.to_int64()
  for indexed_frame in dictionary_frames {
    let frame = indexed_frame.unwrap()
    if frame.header.flag(2) {
      dictionary_copy_bytes_left = append_dictionary(
        frame,
        layout,
        dictionaries,
        limits,
        dictionary_copy_bytes_left,
        "IPC File dictionary delta copy limit",
        allow_nested=false,
      )
    } else {
      dictionary_batch(frame, layout, dictionaries, limits, false)
    }
  }
  let batches = ReadOnlyArray::makei(indexed.length(), index => {
    indexed[index].unwrap()
  })
  { schema: layout.schema, metadata, layout, limits, dictionaries, batches, }
}

///|
pub fn FileReader::num_batches(self : FileReader) -> Int32 {
  self.batches.length()
}

///|
pub fn FileReader::get_batch(
  self : FileReader,
  index : Int32,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  guard self.batches.get(index) is Some(frame) else {
    raise @arrow.Invalid("IPC File batch index out of range")
  }
  record_batch(frame, self.layout, self.dictionaries, self.limits)
}

///|
pub fn read_file(
  input : Bytes,
  limits~ : ReadLimits = ReadLimits::default(),
) -> IpcData raise @arrow.ArrowError {
  let reader = FileReader::new(@arrow.Buffer::new(input).view(), limits~)
  let batches = ReadOnlyArray::makei(reader.num_batches(), index => {
    reader.get_batch(index)
  })
  { schema: reader.schema, batches, }
}
