///|
fn append_dictionary(
  frame : Frame,
  layout : IpcSchema,
  dictionaries : Map[Int64, @arrow.ArrayData],
  limits : ReadLimits,
  copy_bytes_left : Int64,
  copy_limit_error : String,
  allow_nested~ : Bool,
) -> Int64 raise @arrow.ArrowError {
  let id = frame.header.number(0, 8, 0L)
  guard layout.dictionaries.get(id) is Some(field) else {
    raise @arrow.Invalid("unknown IPC dictionary id")
  }
  if field.field.data_type != Utf8 ||
    (!allow_nested && layout.nested_dictionary_ids.contains(id)) {
    raise @arrow.Unsupported("IPC dictionary delta")
  }
  guard dictionaries.get(id) is Some(base) else {
    raise @arrow.Invalid("missing IPC dictionary base for delta")
  }
  let batch = frame.header.required_table(1)
  let rows = batch.number(0, 8, 0L)
  if rows < 0L {
    raise @arrow.Invalid("negative IPC batch row count")
  }
  if rows > limits.max_rows - base.length ||
    rows > limits.max_values_per_batch - base.length {
    raise @arrow.LimitExceeded("IPC dictionary delta row or value limit")
  }
  let delta = dictionary_values(frame, batch, field, dictionaries, limits)
  if rows == 0L {
    return copy_bytes_left
  }
  let (merged, copied) = merge_dictionary(
    base,
    delta,
    limits.max_body_bytes.to_int64(),
    copy_bytes_left,
    copy_limit_error,
  )
  dictionaries.set(id, merged)
  copy_bytes_left - copied
}

///|
fn merge_dictionary(
  base : @arrow.ArrayData,
  delta : @arrow.ArrayData,
  byte_limit : Int64,
  copy_bytes_left : Int64,
  copy_limit_error : String,
) -> (@arrow.ArrayData, Int64) raise @arrow.ArrowError {
  let length = base.length + delta.length
  // Validated Utf8 inputs have Int32-sized offset buffers. Their combined
  // length, offsets, bitmap and value bytes can all be counted in Int64.
  let offset_size = dictionary_offset_size(length)
  if offset_size > byte_limit {
    raise @arrow.LimitExceeded("IPC dictionary delta normalized byte limit")
  }
  let inputs = [@arrow.BinaryArray::new(base), @arrow.BinaryArray::new(delta)]
  let contents = dictionary_contents(inputs[:])
  let bitmap_size = contents.bitmap_size(length)
  let normalized_size = offset_size + contents.data_size + bitmap_size
  if normalized_size > byte_limit {
    raise @arrow.LimitExceeded("IPC dictionary delta normalized byte limit")
  }
  let copied = dictionary_copy_cost(normalized_size)
  if copied > copy_bytes_left {
    raise @arrow.LimitExceeded(copy_limit_error)
  }
  let offsets = @buffer.Buffer(capacity=offset_size.to_int())
  let data = @buffer.Buffer(capacity=contents.data_size.to_int())
  let bitmap = @buffer.Buffer(capacity=bitmap_size.to_int())
  offsets.write_int_le(0)
  let mut row = 0L
  let mut bits = 0
  for input in inputs {
    for index in 0L..<input.data.length {
      let bit = (row % 8L).to_int()
      if input.get(index) is Some(value) {
        data.write_bytesview(value.as_bytes_view())
        bits = bits | (1 << bit)
      }
      offsets.write_int_le(data.length())
      row += 1L
      if contents.has_nulls && (bit == 7 || row == length) {
        bitmap.write_byte(bits.to_byte())
        bits = 0
      }
    }
  }
  let validity = if contents.has_nulls {
    Some(
      @arrow.Bitmap::new(@arrow.Buffer::new(bitmap.to_bytes()).view(), length),
    )
  } else {
    None
  }
  let values = @arrow.ArrayData::new(
    Utf8,
    length,
    buffers=[
      @arrow.Buffer::new(offsets.to_bytes()).view(),
      @arrow.Buffer::new(data.to_bytes()).view(),
    ],
    validity?,
  )
  (values, copied)
}

///|
fn dictionary_offset_size(length : Int64) -> Int64 {
  (length + 1L) * 4L
}

///|
fn dictionary_copy_cost(normalized_size : Int64) -> Int64 {
  // Each byte is written to staging and then to an immutable buffer.
  normalized_size * 2L
}

///|
priv struct DictionaryContents {
  data_size : Int64
  has_nulls : Bool
}

///|
fn DictionaryContents::bitmap_size(
  self : DictionaryContents,
  length : Int64,
) -> Int64 {
  if self.has_nulls {
    (length + 7L) / 8L
  } else {
    0L
  }
}

///|
fn dictionary_contents(
  inputs : ArrayView[@arrow.BinaryArray],
) -> DictionaryContents raise @arrow.ArrowError {
  let mut data_size = 0L
  let mut has_nulls = false
  for input in inputs {
    for index in 0L..<input.data.length {
      match input.get(index) {
        Some(value) => data_size += value.length.to_int64()
        None => has_nulls = true
      }
    }
  }
  { data_size, has_nulls, }
}
