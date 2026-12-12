///|
priv struct WriteBatch {
  body : WireBytes
  nodes : Array[(Int64, Int64)]
  buffers : Array[(Int64, Int64)]
  variadic_counts : Array[Int64]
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
  let unset = if validity { bitmap_null_count(bits, start, length) } else { 0L }
  match bits {
    None => ()
    Some(bits) =>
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
  self.buffers.push(
    (offset.to_int64(), (self.body.bytes.length() - offset).to_int64()),
  )
  self.body.align(8)
  unset
}

///|
fn bitmap_null_count(
  bits : @arrow.Bitmap?,
  start : Int64,
  length : Int64,
) -> Int64 {
  let mut unset = 0L
  if bits is Some(bits) {
    for i in 0L..<length {
      if bits.get(start + i) != Some(true) {
        unset += 1L
      }
    }
  }
  unset
}

///|
fn array_offset(
  column : @arrow.ArrayData,
  index : Int64,
  width : Int32,
) -> Int64 raise @arrow.ArrowError {
  signed(
    column.buffers[0],
    ((column.offset + index) * width.to_int64()).to_int(),
    width,
  )
}

///|
// A zero-row view can legally have an empty offsets buffer.
fn list_child_range(
  column : @arrow.ArrayData,
  width~ : Int32 = 4,
) -> (Int64, Int64) raise @arrow.ArrowError {
  if column.length == 0L {
    (0L, 0L)
  } else {
    let first = array_offset(column, 0L, width)
    (first, array_offset(column, column.length, width) - first)
  }
}

///|
fn has_writer_fixed_size_list(schema : @arrow.Schema) -> Bool {
  schema.fields.iter().any(field => field.data_type is FixedSizeList(_, _))
}

///|
fn has_writer_struct_large_list(schema : @arrow.Schema) -> Bool {
  schema.fields
  .iter()
  .any(field => {
    match field.data_type {
      Struct(members) =>
        members.iter().any(child => child.data_type is LargeList(_))
      _ => false
    }
  })
}

///|
fn fixed_size_list_child(
  column : @arrow.ArrayData,
  width : Int32,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let child = column.children[0]
  let width = width.to_int64()
  if width == 0L {
    return child.slice(0L, 0L)
  }
  // Bound the parent extent before multiplication. Child positions are
  // logical, and slice applies the child's separately validated offset.
  let capacity = child.length / width
  if column.offset > capacity || column.length > capacity - column.offset {
    raise @arrow.Invalid("IPC writer FixedSizeList child extent")
  }
  child.slice(column.offset * width, column.length * width)
}

///|
fn WriteBatch::offsets(
  self : WriteBatch,
  column : @arrow.ArrayData,
  width : Int32,
  first : Int64,
) -> Int64 raise @arrow.ArrowError {
  let start = self.body.bytes.length()
  self.body.number(width, 0L)
  let mut last = first
  for index in 1L..<=column.length {
    last = array_offset(column, index, width)
    self.body.number(width, last - first)
  }
  self.buffers.push(
    (start.to_int64(), (self.body.bytes.length() - start).to_int64()),
  )
  self.body.align(8)
  last - first
}

///|
fn WriteBatch::variable(
  self : WriteBatch,
  column : @arrow.ArrayData,
  width : Int32,
) -> Unit raise @arrow.ArrowError {
  let first = if column.length == 0L {
    0L
  } else {
    array_offset(column, 0L, width)
  }
  let size = self.offsets(column, width, first)
  let data = column.buffers[1].slice(first.to_int(), size.to_int())
  self.body_buffer(data.as_bytes_view())
}

///|
fn write_fixed_width(kind : @arrow.DataType) -> Int32 raise @arrow.ArrowError {
  match kind {
    Integer(kind) | Dictionary(kind, Utf8 | Integer(Int64), _) =>
      write_integer_layout(kind).0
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
    BinaryView | Utf8View => self.view_column(column)
    List(_) | LargeList(_) | Map(_, _) => {
      // Offsets are child-logical positions, even for slots hidden by a null parent.
      let width = if kind is LargeList(_) { 8 } else { 4 }
      let (first, length) = list_child_range(column, width~)
      ignore(self.offsets(column, width, first))
      self.column(column.children[0].slice(first, length))
    }
    FixedSizeList(_, width) => self.column(fixed_size_list_child(column, width))
    Struct(_) =>
      for child in column.children {
        // The parent offset is relative to each child's logical view.
        // Each child writes its own validity, including slots hidden by the parent.
        self.column(child.slice(column.offset, length))
      }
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
  lz4~ : Bool = false,
) -> Int32 raise @arrow.ArrowError {
  let table = if lz4 {
    self.table([8, 4, 4, 4])
  } else if !batch.variadic_counts.is_empty() {
    self.table([8, 4, 4, 0, 4])
  } else {
    self.table([8, 4, 4])
  }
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
  if lz4 {
    let compression = self.table([]) // BodyCompression defaults to LZ4_FRAME and BUFFER.
    self.link(table.slots[3], compression.pos)
  } else if !batch.variadic_counts.is_empty() {
    let counts = self.vector(batch.variadic_counts.length(), 8, 8)
    self.link(table.slots[4], counts)
    for index, count in batch.variadic_counts {
      self.put(counts + 4 + 8 * index, 8, count)
    }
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
// Uncompressed record metadata includes the two aligned vector headers.
const IPC_RECORD_METADATA_BASE : Int64 = 96L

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
  is_delta~ : Bool = false,
  body_limit~ : Int32 = output.limit,
  lz4_budget? : Lz4BatchBudget,
  preflighted~ : Bool = false,
  validate_batch? : @arrow.RecordBatch,
) -> WrittenBlock raise @arrow.ArrowError {
  let available = output.limit - output.bytes.length()
  let available_body = body_limit.min(available)
  let body_limit = if !preflighted &&
    lz4_budget is None &&
    columns
    .iter()
    .any(column => {
      match column.data_type {
        BinaryView
        | Utf8View
        | List({ data_type: Struct(_), .. })
        | LargeList(_)
        | Map(_, _) => true
        Struct(members) =>
          members
          .iter()
          .any(child => child.data_type is (List(_) | LargeList(_)))
        _ => false
      }
    }) {
    let limit = available_body.min(limits.max_body_bytes)
    preflight_nested_batch(columns, limits.max_metadata_bytes, limit, available)
    limit
  } else {
    available_body
  }
  if validate_batch is Some(batch) {
    batch.validate_full()
  }
  let data = if lz4_budget is Some(budget) {
    write_lz4_batch(columns, budget, available_body, available)
  } else {
    let data = {
      body: WireBytes::new(body_limit),
      nodes: [],
      buffers: [],
      variadic_counts: [],
    }
    for column in columns {
      data.column(column)
    }
    data
  }
  let metadata = WireBytes::new(limits.max_metadata_bytes)
  let body_size = data.body.bytes.length().to_int64()
  let tag = if dictionary_id is Some(_) { 2L } else { 3L }
  let message = metadata.write_message(tag, body_size)
  if dictionary_id is Some(id) {
    let dictionary = if is_delta {
      let table = metadata.table([8, 4, 1])
      metadata.put(table.slots[2], 1, 1L)
      table
    } else {
      metadata.table([8, 4]) // isDelta defaults to false.
    }
    metadata.link(message.slots[2], dictionary.pos)
    metadata.put(dictionary.slots[0], 8, id)
    let encoded = metadata.write_record_batch(data, rows)
    metadata.link(dictionary.slots[1], encoded)
  } else {
    let encoded = metadata.write_record_batch(
      data,
      rows,
      lz4=lz4_budget is Some(_),
    )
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
  if left.data_type is Integer(Int64) {
    let left = @arrow.PrimitiveArray::signed(left)
    let right = @arrow.PrimitiveArray::signed(right)
    // get compares validity and the exact signed value at each logical slot.
    // Payload bytes under a null do not participate in dictionary identity.
    for index in 0L..<left.data.length {
      if left.get(index) != right.get(index) {
        return false
      }
    }
    true
  } else {
    dictionary_prefix(left, right)
  }
}

///|
fn writer_dictionary_changed(
  previous : @arrow.ArrayData?,
  values : @arrow.ArrayData,
  allow_replacement : Bool,
) -> Bool raise @arrow.ArrowError {
  if previous is Some(previous) {
    if same_dictionary(previous, values) {
      return false
    }
    if !allow_replacement {
      raise @arrow.Unsupported(
        "IPC writer requires stable dictionaries across batches",
      )
    }
  }
  true
}

///|
fn check_writer_dictionary_rows(
  values : @arrow.ArrayData,
  limits : ReadLimits,
) -> Unit raise @arrow.ArrowError {
  if values.length > limits.max_rows ||
    values.length > limits.max_values_per_batch {
    raise @arrow.LimitExceeded("IPC writer dictionary row or value limit")
  }
}

///|
fn dictionary_prefix(
  left : @arrow.ArrayData,
  right : @arrow.ArrayData,
) -> Bool raise @arrow.ArrowError {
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
fn dictionary_delta_cost(
  values : @arrow.ArrayData,
  byte_limit : Int64,
  copy_bytes_left : Int64,
) -> Int64? raise @arrow.ArrowError {
  // The new snapshot has exactly the logical contents that the reader would
  // merge. Count them before slicing or encoding the tail.
  let offsets = dictionary_offset_size(values.length)
  if offsets > byte_limit || dictionary_copy_cost(offsets) > copy_bytes_left {
    return None
  }
  let contents = dictionary_contents([@arrow.BinaryArray::new(values)])
  let normalized = offsets +
    contents.data_size +
    contents.bitmap_size(values.length)
  let copied = dictionary_copy_cost(normalized)
  if normalized > byte_limit || copied > copy_bytes_left {
    None
  } else {
    Some(copied)
  }
}

///|
fn writer_remaining_values(
  remaining : Int64,
  length : Int64,
  count : Int64,
) -> Int64 raise @arrow.ArrowError {
  // Check before multiplying, since bufferless children can have huge lengths.
  if count != 0L && length > remaining / count {
    raise @arrow.LimitExceeded("IPC writer batch row or value limit")
  }
  remaining - length * count
}

///|
fn check_writer_batch(
  batch : @arrow.RecordBatch,
  schema : @arrow.Schema,
  limits : ReadLimits,
  validate_values~ : Bool = true,
) -> Unit raise @arrow.ArrowError {
  if batch.schema != schema {
    raise @arrow.Invalid("IPC writer batch schema differs from its container")
  }
  let rows = batch.num_rows
  if rows > limits.max_rows {
    raise @arrow.LimitExceeded("IPC writer batch row or value limit")
  }
  let mut values_left = limits.max_values_per_batch
  for column in batch.columns {
    if rows > values_left {
      raise @arrow.LimitExceeded("IPC writer batch row or value limit")
    }
    values_left -= rows
    match column.data_type {
      FixedSizeList(_, width) =>
        values_left = writer_remaining_values(
          values_left,
          rows,
          width.to_int64(),
        )
      List(_) => {
        let (_, length) = list_child_range(column)
        let element = column.children[0]
        let descendants = if element.data_type is Struct(_) {
          1L + element.children.length().to_int64()
        } else {
          1L
        }
        values_left = writer_remaining_values(values_left, length, descendants)
      }
      LargeList(_) => {
        let (_, length) = list_child_range(column, width=8)
        values_left = writer_remaining_values(values_left, length, 1L)
      }
      Map(_, _) => {
        let (first, length) = list_child_range(column)
        // Check the selected range before using its length in the budget.
        let entries = column.children[0].slice(first, length)
        values_left = writer_remaining_values(values_left, entries.length, 3L)
      }
      Struct(_) => {
        values_left = writer_remaining_values(
          values_left,
          rows,
          column.children.length().to_int64(),
        )
        for child in column.children {
          if child.data_type is (List(_) | LargeList(_)) {
            // Apply the Struct view before reading the child's offsets.
            let list = child.slice(column.offset, rows)
            let width = if child.data_type is LargeList(_) { 8 } else { 4 }
            let (first, length) = list_child_range(list, width~)
            let leaf = list.children[0].slice(first, length)
            values_left = writer_remaining_values(values_left, leaf.length, 1L)
          }
        }
      }
      _ => ()
    }
  }
  if validate_values {
    batch.validate_full()
  }
}

///|
fn WireBytes::write_schema_frame(
  output : WireBytes,
  schema : @arrow.Schema,
  limits : ReadLimits,
  nested_ids? : Map[Int32, Map[Int32, Int64]],
  reserved_suffix? : Int32,
) -> Unit raise @arrow.ArrowError {
  let schema_message = match reserved_suffix {
    Some(suffix) =>
      output.bounded_metadata(
        limits.max_metadata_bytes,
        8 + suffix, // Continuation and metadata length.
        "IPC writer schema output byte limit",
      )
    None => WireBytes::new(limits.max_metadata_bytes)
  }
  let message = schema_message.write_message(1L, 0L)
  let encoded_schema = schema_message.write_schema(schema, limits, nested_ids?)
  schema_message.link(message.slots[2], encoded_schema)
  output.write_frame(schema_message)
}

///|
fn WireBytes::write_batches(
  output : WireBytes,
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  limits : ReadLimits,
  allow_replacement~ : Bool,
  emit_deltas~ : Bool = false,
  nested_dictionaries~ : Bool = false,
) -> WrittenBlocks raise @arrow.ArrowError {
  let fixed_size_list = has_writer_fixed_size_list(schema)
  let int64_dictionaries = has_int64_writer_dictionaries(schema)
  let struct_large_list = !emit_deltas && has_writer_struct_large_list(schema)
  let preflight = nested_dictionaries ||
    fixed_size_list ||
    int64_dictionaries ||
    struct_large_list
  let has_views = schema.fields
    .iter()
    .any(field => field.data_type is (BinaryView | Utf8View))
  if emit_deltas && has_views {
    raise @arrow.Unsupported(
      "IPC Stream dictionary delta writer does not support top-level BinaryView or Utf8View",
    )
  }
  check_writer_schema(
    schema,
    limits,
    nested_dictionaries~,
    allow_fixed_size_list=!emit_deltas,
    allow_large_list=!emit_deltas,
    allow_struct_large_list=!emit_deltas,
  )
  if emit_deltas && int64_dictionaries {
    raise @arrow.Unsupported("IPC writer requires Utf8 dictionary values")
  }
  let (fields, nested_ids) = writer_dictionary_fields(schema)
  let dictionary_fields = if batches.is_empty() { [] } else { fields }
  let schema_and_records = 1L + batches.length().to_int64()
  let message_limit = limits.max_messages.to_int64()
  if schema_and_records + dictionary_fields.length().to_int64() > message_limit {
    raise @arrow.LimitExceeded("IPC writer message limit")
  }
  // The Stream prefix already excludes the end marker for preflighted writes.
  let reserved_suffix = if fixed_size_list ||
    int64_dictionaries ||
    struct_large_list ||
    (nested_dictionaries && has_list_element_writer_dictionaries(schema)) {
    Some(0)
  } else {
    None
  }
  output.write_schema_frame(schema, limits, nested_ids~, reserved_suffix?)
  let dictionaries = []
  let records = []
  let active : Map[Int64, @arrow.ArrayData] = Map(
    [],
    capacity=dictionary_fields.length(),
  )
  // A LargeList schema uses the body cap for sibling dictionary frames too.
  let body_limit = if emit_deltas ||
    preflight ||
    schema.fields.iter().any(field => field.data_type is LargeList(_)) {
    limits.max_body_bytes
  } else {
    output.limit
  }
  let byte_limit = limits.max_body_bytes.to_int64()
  let mut copy_bytes_left = byte_limit
  for batch in batches {
    check_writer_batch(
      batch,
      schema,
      limits,
      validate_values=!preflight && !has_views,
    )
    let pending = if preflight {
      let pending = output.preflight_stream_dictionary_batch(
        batch,
        dictionary_fields,
        active,
        limits,
        message_limit - schema_and_records - dictionaries.length().to_int64(),
        allow_replacement~,
      )
      batch.validate_full()
      pending
    } else {
      dictionary_fields
    }
    let rows = batch.num_rows
    for field in pending {
      let values = field.values(batch)
      let previous = active.get(field.id)
      if !preflight {
        if !writer_dictionary_changed(previous, values, allow_replacement) {
          continue
        }
        if schema_and_records + dictionaries.length().to_int64() >=
          message_limit {
          raise @arrow.LimitExceeded("IPC writer message limit")
        }
        check_writer_dictionary_rows(values, limits)
      }
      let mut payload = values
      let mut is_delta = false
      if emit_deltas &&
        previous is Some(base) &&
        base.length < values.length &&
        dictionary_prefix(base, values) &&
        dictionary_delta_cost(values, byte_limit, copy_bytes_left) is Some(cost) {
        payload = values.slice(base.length, values.length - base.length)
        is_delta = true
        copy_bytes_left -= cost
      }
      dictionaries.push(
        output.write_batch_frame(
          [payload],
          payload.length,
          limits,
          dictionary_id=field.id,
          is_delta~,
          body_limit~,
          preflighted=preflight,
        ),
      )
      active[field.id] = values
    }
    records.push(
      output.write_batch_frame(
        batch.columns,
        rows,
        limits,
        body_limit~,
        preflighted=preflight,
        validate_batch?=if has_views && !preflight { Some(batch) } else { None },
      ),
    )
  }
  { dictionaries, records, }
}

///|
fn WireBytes::write_eos(self : WireBytes) -> Unit raise @arrow.ArrowError {
  self.number(4, -1L)
  self.number(4, 0L)
}

///|
const IPC_WRITE_MAX_BYTES : Int32 = 64 * 1024 * 1024

///|
fn new_ipc_output(limit~ : Int32 = IPC_WRITE_MAX_BYTES) -> WireBytes {
  WireBytes::new(limit)
}

///|
/// Encodes non-compressed IPC V5 Stream bytes from ordered record batches.
/// Supports Null, Boolean, numeric, temporal, binary and UTF-8 scalar columns,
/// including top-level BinaryView and Utf8View. Top-level standard List and Struct may
/// contain scalar leaves, including List of scalar Struct and Struct with
/// scalar, standard List-of-scalar or LargeList-of-scalar members.
/// LargeList is supported as a top-level column or a direct member of a
/// top-level Struct. Its elements are the same scalars as in standard List,
/// with normalized little-endian Int64 offsets for the LargeList itself.
/// Top-level Map columns use Utf8 keys and these same scalar value types.
/// Their entries and keys must be physically non-null.
/// Top-level FixedSizeList columns support immediate signed and unsigned
/// 8-, 16-, 32- and 64-bit integer elements and Float16, Float32 and Float64.
/// Top-level Utf8 and signed Int64 dictionary columns retain their index type
/// and ordering. Logically equal dictionaries are reused. A change emits a
/// full replacement before the dependent record batch, including an append.
/// Utf8 dictionaries used as elements of a top-level standard List follow
/// the same replacement rules, including batches with no selected child slots.
/// Utf8 dictionaries in direct Struct members of a top-level List must retain
/// their logical dictionary values and order across all batches.
/// Schema and field metadata require explicit values; empty values are valid.
/// The stream is limited to 64 MiB and the default reader's schema/batch limits.
pub fn write_stream(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
) -> Bytes raise @arrow.ArrowError {
  write_stream_with_limits(
    schema,
    batches,
    ReadLimits::default(),
    emit_deltas=false,
  )
}

///|
/// Encodes an uncompressed IPC V5 Stream with opt-in top-level Utf8 dictionary
/// deltas. Equal dictionaries are reused. A strict logical extension emits
/// only the appended values when the default reader can merge them within
/// its cumulative copy budget. Other changes emit full replacements.
/// Returns Unsupported for top-level BinaryView, Utf8View, FixedSizeList,
/// LargeList or signed Int64 dictionaries, even without batches. A LargeList
/// member of a top-level Struct also returns Unsupported.
pub fn write_stream_with_dictionary_deltas(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
) -> Bytes raise @arrow.ArrowError {
  write_stream_with_limits(
    schema,
    batches,
    ReadLimits::default(),
    emit_deltas=true,
  )
}

///|
fn write_stream_with_limits(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  limits : ReadLimits,
  emit_deltas~ : Bool,
  output_limit~ : Int32 = IPC_WRITE_MAX_BYTES,
) -> Bytes raise @arrow.ArrowError {
  let nested_dictionaries = !emit_deltas &&
    has_nested_writer_dictionaries(schema)
  let output = new_ipc_output(limit=output_limit)
  // Keep the end marker within the preflight budget.
  let prefix = if has_writer_fixed_size_list(schema) ||
    has_int64_writer_dictionaries(schema) ||
    (!emit_deltas && has_writer_struct_large_list(schema)) ||
    (nested_dictionaries && has_list_element_writer_dictionaries(schema)) {
    { ..output, limit: output_limit.max(0) - 8, }
  } else if nested_dictionaries {
    { ..output, limit: output_limit - 8, }
  } else {
    output
  }
  ignore(
    prefix.write_batches(
      schema,
      batches,
      limits,
      allow_replacement=true,
      emit_deltas~,
      nested_dictionaries~,
    ),
  )
  output.write_eos()
  Bytes::from_array(output.bytes[:])
}
