///|
// Store long values in row order in one buffer. Count repeated or overlapping
// source spans once for every output descriptor that selects them.
fn WriteBatchBudget::view_column(
  self : WriteBatchBudget,
  column : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  self.metadata_left -= 8L // variadicBufferCounts entry
  if column.length > self.body_left / 16L {
    raise @arrow.LimitExceeded("IPC writer View descriptor limit")
  }
  self.buffer(column.length * 16L)
  let nulls = bitmap_null_count(column.validity, column.offset, column.length)
  self.buffer(if nulls == 0L { 0L } else { (column.length + 7L) / 8L })
  let values = @arrow.BinaryArray::new(column)
  let mut size = 0L
  for index in 0L..<column.length {
    if values.get(index) is Some(value) && value.length > 12 {
      if size == 0L && self.metadata_left < 16L {
        raise @arrow.LimitExceeded("IPC writer View buffer metadata limit")
      }
      // Both the body budget and descriptor offsets use signed 32-bit sizes.
      let length = value.length.to_int64()
      if length > self.body_left - size {
        raise @arrow.LimitExceeded("IPC writer View payload limit")
      }
      size += length
    }
  }
  if size != 0L {
    self.buffer(size)
  }
}

///|
fn WriteBatch::view_column(
  self : WriteBatch,
  column : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  let values = @arrow.BinaryArray::new(column)
  let descriptor_size = (column.length * 16L).to_int()
  let descriptors = self.body.reserve(descriptor_size)
  self.buffers.push((descriptors.to_int64(), descriptor_size.to_int64()))
  let payload = self.body.bytes.length()
  for index in 0L..<column.length {
    guard values.get(index) is Some(value) else { continue }
    let pos = descriptors + 16 * index.to_int()
    self.body.put(pos, 4, value.length.to_int64())
    let bytes = value.as_bytes_view()
    let prefix_size = if value.length <= 12 { value.length } else { 4 }
    for i in 0..<prefix_size {
      self.body.bytes[pos + 4 + i] = bytes[i]
    }
    if value.length > 12 {
      // Buffer index stays zero. All offsets are relative to this column's payload.
      self.body.put(
        pos + 12,
        4,
        (self.body.bytes.length() - payload).to_int64(),
      )
      self.body.append(bytes)
    }
  }
  let size = self.body.bytes.length() - payload
  self.variadic_counts.push(if size == 0 { 0L } else { 1L })
  if size != 0 {
    self.buffers.push((payload.to_int64(), size.to_int64()))
    self.body.align(8)
  }
}
