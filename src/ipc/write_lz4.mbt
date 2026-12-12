///|
priv struct Lz4BatchBudget {
  mut raw : Int64
  mut padded_raw : Int64
  mut nodes : Int64
  mut descriptors : Int64
  mut minimum_wire : Int64
  mut nonempty : Int64
  mut largest_buffer : Int64
}

///|
// A nonempty standard frame requires at least 7 header bytes, 4 for the
// block size, at least 1 byte of block data, and 4 for the end marker.
const LZ4_MIN_FRAME_BYTES : Int64 = 16L

///|
fn Lz4BatchBudget::buffer(
  self : Lz4BatchBudget,
  size : Int64,
  raw_limit : Int64,
) -> Unit raise @arrow.ArrowError {
  // The Reader limits decoded payload bytes; ordinary File size also
  // includes alignment padding between buffers.
  let padded = (size + 7L) / 8L * 8L
  if size > raw_limit - self.raw {
    raise @arrow.LimitExceeded("IPC writer LZ4 raw body limit")
  }
  self.descriptors += 1L
  self.raw += size
  self.padded_raw += padded
  if size > 0L {
    self.nonempty += 1L
    self.minimum_wire += 8L + (size.min(LZ4_MIN_FRAME_BYTES) + 7L) / 8L * 8L
  }
  self.largest_buffer = self.largest_buffer.max(size)
}

///|
fn Lz4BatchBudget::column(
  self : Lz4BatchBudget,
  column : @arrow.ArrayData,
  raw_limit : Int64,
) -> Unit raise @arrow.ArrowError {
  self.nodes += 1L
  let kind = column.data_type
  if kind is Null {
    return
  }
  let rows = column.length
  let bitmap_size = (rows + 7L) / 8L
  let validity = if bitmap_null_count(column.validity, column.offset, rows) !=
    0L {
    bitmap_size
  } else {
    0L
  }
  self.buffer(validity, raw_limit)
  match kind {
    FixedSizeList(_, width) =>
      self.column(fixed_size_list_child(column, width), raw_limit)
    List(_) | LargeList(_) | Map(_, _) => {
      let width = if kind is LargeList(_) { 8 } else { 4 }
      self.buffer((rows + 1L) * width.to_int64(), raw_limit)
      let (first, selected) = list_child_range(column, width~)
      let child = column.children[0].slice(first, selected)
      if kind is Map(_, _) {
        check_map_entries(child)
      }
      self.column(child, raw_limit)
    }
    Struct(_) =>
      for child in column.children {
        self.column(child.slice(column.offset, rows), raw_limit)
      }
    Boolean => self.buffer(bitmap_size, raw_limit)
    Binary | Utf8 | LargeBinary | LargeUtf8 => {
      let width = if kind is (Binary | Utf8) { 4 } else { 8 }
      self.buffer((rows + 1L) * width.to_int64(), raw_limit)
      let size = if rows > 0L {
        array_offset(column, rows, width) - array_offset(column, 0L, width)
      } else {
        0L
      }
      self.buffer(size, raw_limit)
    }
    _ => self.buffer(rows * write_fixed_width(kind).to_int64(), raw_limit)
  }
}

///|
fn Lz4BatchBudget::raw_metadata(self : Lz4BatchBudget) -> Int64 {
  IPC_RECORD_METADATA_BASE + 16L * (self.nodes + self.descriptors)
}

///|
// The BodyCompression table and its vtable add eight bytes.
fn Lz4BatchBudget::wire_metadata(self : Lz4BatchBudget) -> Int64 {
  self.raw_metadata() + 8L
}

///|
fn preflight_lz4_batch(
  columns : ReadOnlyArray[@arrow.ArrayData],
  raw_limit : Int32,
  metadata_limit : Int32,
) -> Lz4BatchBudget raise @arrow.ArrowError {
  let budget = {
    raw: 0L,
    padded_raw: 0L,
    nodes: 0L,
    descriptors: 0L,
    minimum_wire: 0L,
    nonempty: 0L,
    largest_buffer: 0L,
  }
  // The File schema and each batch have already passed the writer whitelist.
  for column in columns {
    budget.column(column, raw_limit.to_int64())
  }
  if budget.wire_metadata() > metadata_limit.to_int64() {
    raise @arrow.LimitExceeded("IPC writer LZ4 record metadata limit")
  }
  budget
}

///|
fn write_lz4_batch(
  columns : ReadOnlyArray[@arrow.ArrayData],
  budget : Lz4BatchBudget,
  wire_limit : Int32,
  workspace_limit : Int32,
) -> WriteBatch raise @arrow.ArrowError {
  if budget.minimum_wire > wire_limit.to_int64() {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
  // The raw builder and its Bytes copy can coexist. The encoded body adds
  // at most one int64 prefix per nonempty buffer because it can store raw.
  // One fixed output and one encoder are reused for all frame candidates.
  let wire_bound = (budget.padded_raw + 8L * budget.nonempty).min(
    wire_limit.to_int64(),
  )
  let candidate = (budget.largest_buffer - 1L).min(wire_bound / 8L * 8L - 8L)
  let scratch = if candidate >= LZ4_MIN_FRAME_BYTES { candidate } else { 0L }
  let encoder_memory = if scratch == 0L {
    0L
  } else {
    @lz4.encoder_memory_bound()
  }
  if 2L * budget.padded_raw + wire_bound + scratch + encoder_memory >
    workspace_limit.to_int64() {
    raise @arrow.LimitExceeded("IPC writer LZ4 compression workspace limit")
  }

  let raw_size = budget.padded_raw.to_int()
  let raw = {
    body: {
      bytes: Array(capacity=raw_size),
      limit: raw_size,
      metadata_limit_reason: None,
    },
    nodes: [],
    buffers: [],
    variadic_counts: [],
  }
  for column in columns {
    raw.column(column)
  }
  let source = Bytes::from_array(raw.body.bytes[:])
  let wire_size = wire_bound.to_int()
  let body : WireBytes = {
    bytes: Array(capacity=wire_size),
    limit: wire_size,
    metadata_limit_reason: None,
  }
  let frame = FixedArray::make(scratch.to_int(), b'\x00')
  let encoder = if scratch > 0L {
    Some(@lz4.Encoder(linked=false, checksum=false))
  } else {
    None
  }
  for i, descriptor in raw.buffers {
    let (start, size) = descriptor
    let offset = body.bytes.length()
    if size == 0L {
      raw.buffers[i] = (offset.to_int64(), 0L)
      continue
    }
    let data = source[start.to_int():(start + size).to_int()]
    // Limit the candidate to a smaller payload that fits with its prefix
    // and padding in the remaining wire body.
    let candidate = (data.length() - 1).min((wire_size - offset) / 8 * 8 - 8)
    let frame_size = if candidate.to_int64() >= LZ4_MIN_FRAME_BYTES &&
      encoder is Some(encoder) {
      encode_lz4_frame(encoder, data, frame.mut_view(end=candidate))
    } else {
      None
    }
    let length = 8 + frame_size.unwrap_or(data.length())
    body.space((length + 7) / 8 * 8)
    if frame_size is Some(frame_size) {
      body.number(8, size)
      for j in 0..<frame_size {
        body.bytes.push(frame[j])
      }
    } else {
      body.number(8, -1L)
      body.append(data)
    }
    raw.buffers[i] = (offset.to_int64(), length.to_int64())
    body.align(8)
  }
  { body, nodes: raw.nodes, buffers: raw.buffers, variadic_counts: [], }
}

///|
fn encode_lz4_frame(
  encoder : @lz4.Encoder,
  data : BytesView,
  frame : MutArrayView[Byte],
) -> Int32? raise @arrow.ArrowError {
  encoder.reset()
  let status = encoder.step(data, frame, action=Finish) catch {
    _ => raise @arrow.Invalid("IPC writer could not encode LZ4 frame")
  }
  if status is NeedMoreOutput {
    return None
  }
  let size = encoder.last_produced()
  if !(status is Done) ||
    encoder.last_consumed() != data.length() ||
    size < 4 ||
    frame[0] != b'\x04' ||
    frame[1] != b'\x22' ||
    frame[2] != b'\x4d' ||
    frame[3] != b'\x18' {
    raise @arrow.Invalid("IPC writer expected one standard LZ4 frame")
  }
  Some(size)
}
