///|
// Account for body buffers and record metadata before allocating them.
priv struct WriteBatchBudget {
  mut body_left : Int64
  mut metadata_left : Int64
}

///|
fn WriteBatchBudget::buffer(
  self : WriteBatchBudget,
  size : Int64,
) -> Unit raise @arrow.ArrowError {
  if size < 0L || size > self.body_left {
    raise @arrow.LimitExceeded("IPC writer batch body or buffer limit")
  }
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
  if kind is (BinaryView | Utf8View) {
    self.view_column(column)
    return
  }
  let bitmap_size = (length + 7L) / 8L
  let nulls = bitmap_null_count(column.validity, column.offset, length)
  self.buffer(if nulls == 0L { 0L } else { bitmap_size })
  match kind {
    FixedSizeList(_, width) => self.column(fixed_size_list_child(column, width))
    List(_) | LargeList(_) | Map(_, _) => {
      let width = if kind is LargeList(_) { 8 } else { 4 }
      self.buffer((length + 1L) * width.to_int64())
      let (first, selected) = list_child_range(column, width~)
      let child = column.children[0].slice(first, selected)
      if kind is Map(_, _) {
        check_map_entries(child)
      }
      self.column(child)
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
fn check_map_entries(
  entries : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  let keys = entries.children[0].slice(entries.offset, entries.length)
  // Struct availability uses child-logical coordinates. The key slice and
  // entries view each carry their own physical offset into their bitmaps.
  ignore(entries.children[1].slice(entries.offset, entries.length))
  if bitmap_null_count(entries.validity, entries.offset, entries.length) != 0L ||
    bitmap_null_count(keys.validity, keys.offset, keys.length) != 0L {
    raise @arrow.Invalid(
      "IPC writer Map entries and keys must not contain nulls",
    )
  }
}

///|
fn preflight_nested_batch(
  columns : ReadOnlyArray[@arrow.ArrayData],
  metadata_limit : Int32,
  body_limit : Int32,
  available : Int32,
) -> Unit raise @arrow.ArrowError {
  if preflight_batch_size(
      columns,
      metadata_limit,
      body_limit,
      IPC_RECORD_METADATA_BASE,
    ) >
    available.to_int64() {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
}

///|
fn preflight_batch_size(
  columns : ReadOnlyArray[@arrow.ArrayData],
  metadata_limit : Int32,
  body_limit : Int32,
  metadata_overhead : Int64,
) -> Int64 raise @arrow.ArrowError {
  let metadata_limit = metadata_limit.to_int64()
  let body_limit = body_limit.to_int64()
  // The counts vector adds an aligned header and one i64 per View.
  let counts_header = if columns
    .iter()
    .any(column => column.data_type is (BinaryView | Utf8View)) {
    8L
  } else {
    0L
  }
  let budget = {
    body_left: body_limit,
    metadata_left: metadata_limit - metadata_overhead - counts_header,
  }
  for column in columns {
    budget.column(column)
  }
  8L + metadata_limit - budget.metadata_left + body_limit - budget.body_left
}
