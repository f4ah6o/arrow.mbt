///|
fn StreamReader::append_dictionary(
  self : StreamReader,
  frame : Frame,
) -> Unit raise @arrow.ArrowError {
  let id = frame.header.number(0, 8, 0L)
  guard self.layout.dictionaries.get(id) is Some(field) else {
    raise @arrow.Invalid("unknown IPC dictionary id")
  }
  if field.field.data_type != Utf8 ||
    self.layout.nested_dictionary_ids.contains(id) {
    raise @arrow.Unsupported("IPC dictionary delta")
  }
  guard self.dictionaries.get(id) is Some(base) else {
    raise @arrow.Invalid("missing IPC dictionary base for delta")
  }
  let batch = frame.header.required_table(1)
  let rows = batch.number(0, 8, 0L)
  if rows < 0L {
    raise @arrow.Invalid("negative IPC batch row count")
  }
  if rows > self.limits.max_rows - base.length ||
    rows > self.limits.max_values_per_batch - base.length {
    raise @arrow.LimitExceeded("IPC dictionary delta row or value limit")
  }
  let delta = dictionary_values(
    frame,
    batch,
    field,
    self.dictionaries,
    self.limits,
  )
  if rows == 0L {
    return
  }
  let (merged, copied) = merge_dictionary(
    base,
    delta,
    self.limits.max_body_bytes.to_int64(),
    self.dictionary_copy_bytes_left,
  )
  self.dictionaries.set(id, merged)
  self.dictionary_copy_bytes_left -= copied
}

///|
fn merge_dictionary(
  base : @arrow.ArrayData,
  delta : @arrow.ArrayData,
  byte_limit : Int64,
  copy_bytes_left : Int64,
) -> (@arrow.ArrayData, Int64) raise @arrow.ArrowError {
  let length = base.length + delta.length
  // Validated Utf8 inputs have Int32-sized offset buffers. Their combined
  // length, offsets, bitmap and value bytes can all be counted in Int64.
  let offset_size = (length + 1L) * 4L
  if offset_size > byte_limit {
    raise @arrow.LimitExceeded("IPC dictionary delta normalized byte limit")
  }
  let inputs = [@arrow.BinaryArray::new(base), @arrow.BinaryArray::new(delta)]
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
  let bitmap_size = if has_nulls { (length + 7L) / 8L } else { 0L }
  let normalized_size = offset_size + data_size + bitmap_size
  if normalized_size > byte_limit {
    raise @arrow.LimitExceeded("IPC dictionary delta normalized byte limit")
  }
  // Budget writes to the exact-size staging buffers and their immutable
  // copies, across all dictionary IDs and even across full replacements.
  let copied = normalized_size * 2L
  if copied > copy_bytes_left {
    raise @arrow.LimitExceeded("IPC stream dictionary delta copy limit")
  }
  let offsets = @buffer.Buffer(capacity=offset_size.to_int())
  let data = @buffer.Buffer(capacity=data_size.to_int())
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
      if has_nulls && (bit == 7 || row == length) {
        bitmap.write_byte(bits.to_byte())
        bits = 0
      }
    }
  }
  let validity = if has_nulls {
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
