///|
// Preflight batches containing List<Struct> before building the body or
// growing the field node and buffer vectors.
priv struct WriteBatchBudget {
  mut body_left : Int64
  mut metadata_left : Int64
}

///|
fn WriteBatchBudget::buffer(
  self : WriteBatchBudget,
  size : Int64,
) -> Unit raise @arrow.ArrowError {
  // Body buffers begin on eight-byte boundaries.
  let aligned = (size + 7L) / 8L * 8L
  self.body_left -= aligned
  self.metadata_left -= 16L
  if self.body_left < 0L || self.metadata_left < 0L {
    raise @arrow.LimitExceeded("IPC writer batch body or buffer limit")
  }
}

///|
fn WriteBatchBudget::column(
  self : WriteBatchBudget,
  column : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  self.metadata_left -= 16L // FieldNode
  if self.metadata_left < 0L {
    raise @arrow.LimitExceeded("IPC writer field node limit")
  }
  let length = column.length
  let kind = column.data_type
  if kind is Null {
    return
  }
  let bitmap_size = (length + 7L) / 8L
  let nulls = bitmap_null_count(column.validity, column.offset, length)
  self.buffer(if nulls == 0L { 0L } else { bitmap_size })
  match kind {
    List(_) => {
      self.buffer((length + 1L) * 4L)
      let (first, selected) = list_child_range(column)
      self.column(column.children[0].slice(first, selected))
    }
    Struct(_) =>
      for child in column.children {
        self.column(child.slice(column.offset, length))
      }
    Boolean => self.buffer(bitmap_size)
    Binary | Utf8 | LargeBinary | LargeUtf8 => {
      let width = if kind is (Binary | Utf8) { 4 } else { 8 }
      self.buffer((length + 1L) * width.to_int64())
      let size = if length == 0L {
        0L
      } else {
        array_offset(column, length, width) - array_offset(column, 0L, width)
      }
      self.buffer(size)
    }
    _ => self.buffer(length * write_fixed_width(kind).to_int64())
  }
}

///|
fn preflight_list_struct_batch(
  columns : ReadOnlyArray[@arrow.ArrayData],
  limits : ReadLimits,
  available : Int32,
) -> Unit raise @arrow.ArrowError {
  // The uncompressed record message, including two aligned vector headers,
  // occupies 96 bytes before counting the 16-byte nodes and buffers.
  let metadata_overhead = 96L
  let metadata_limit = limits.max_metadata_bytes.to_int64()
  let body_limit = limits.max_body_bytes.min(available).to_int64()
  let budget = {
    body_left: body_limit,
    metadata_left: metadata_limit - metadata_overhead,
  }
  for column in columns {
    budget.column(column)
  }
  let frame = 8L +
    metadata_limit -
    budget.metadata_left +
    body_limit -
    budget.body_left
  if frame > available.to_int64() {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
}
