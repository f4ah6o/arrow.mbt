///|
fn WireBytes::put_block(
  self : WireBytes,
  vector : Int32,
  index : Int32,
  block : WrittenBlock,
) -> Unit {
  let pos = vector + 4 + index * 24
  self.put(pos, 8, block.offset)
  self.put(pos + 8, 4, block.metadata_size)
  self.put(pos + 16, 8, block.body_size)
}

///|
fn WireBytes::write_footer(
  self : WireBytes,
  schema : @arrow.Schema,
  blocks : WrittenBlocks,
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
) -> Unit raise @arrow.ArrowError {
  let (dictionaries, records) = self.prepare_footer(
    schema,
    blocks.dictionaries.length(),
    blocks.records.length(),
    metadata,
    limits,
  )
  for index, block in blocks.dictionaries {
    self.put_block(dictionaries, index, block)
  }
  for index, block in blocks.records {
    self.put_block(records, index, block)
  }
}

///|
fn WireBytes::prepare_footer(
  self : WireBytes,
  schema : @arrow.Schema,
  dictionary_count : Int32,
  record_count : Int32,
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
  nested_ids? : Map[Int32, Map[Int32, Int64]],
) -> (Int32, Int32) raise @arrow.ArrowError {
  ignore(self.reserve(4))
  let footer = self.table([
    2,
    4,
    if dictionary_count == 0 {
      0
    } else {
      4
    },
    4,
    if metadata.is_empty() {
      0
    } else {
      4
    },
  ])
  self.link(0, footer.pos)
  self.put(footer.slots[0], 2, 4L) // V5
  let schema_pos = self.write_schema(schema, limits, nested_ids?)
  self.link(footer.slots[1], schema_pos)
  let dictionaries = if dictionary_count != 0 {
    let vector = self.vector(dictionary_count, 24, 8)
    self.link(footer.slots[2], vector)
    vector
  } else {
    0
  }
  if record_count.to_int64() * 24L + 4L > self.limit.to_int64() {
    raise @arrow.LimitExceeded(
      self.metadata_limit_reason.unwrap_or("IPC writer byte limit"),
    )
  }
  let records = self.vector(record_count, 24, 8)
  self.link(footer.slots[3], records)
  if !metadata.is_empty() {
    let metadata_pos = self.write_metadata(metadata, limits.max_fields)
    self.link(footer.slots[4], metadata_pos)
  }
  self.align(8)
  (dictionaries, records)
}

///|
/// Encodes a non-compressed IPC V5 File with footer-indexed record batches.
/// Supports the same column types and limits as `write_stream`.
/// Top-level LargeList columns and LargeList members of top-level Struct
/// columns use normalized signed 64-bit offsets and support the same
/// immediate scalar elements as standard List.
/// Top-level FixedSizeList columns support immediate signed and unsigned
/// 8-, 16-, 32- and 64-bit integer elements and Float16, Float32 and Float64.
/// Each dictionary field must have the same values in the same order in all batches.
/// File footer metadata is separate from schema and field metadata; all require
/// explicit values, which may be empty.
pub fn write_file(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  metadata~ : ReadOnlyArray[@arrow.KeyValue] = [],
) -> Bytes raise @arrow.ArrowError {
  write_file_with_limits(schema, batches, metadata, ReadLimits::default())
}

///|
fn write_file_with_limits(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
  lz4~ : Bool = false,
  output_limit~ : Int32 = IPC_WRITE_MAX_BYTES,
) -> Bytes raise @arrow.ArrowError {
  if lz4 {
    return write_lz4_file(schema, batches, metadata, limits, output_limit)
  }
  let nested_dictionaries = has_nested_writer_dictionaries(schema)
  if nested_dictionaries ||
    has_writer_fixed_size_list(schema) ||
    has_int64_writer_dictionaries(schema) ||
    has_writer_struct_large_list(schema) {
    return write_file_preflighted(
      schema,
      batches,
      metadata,
      limits,
      output_limit,
      nested_dictionaries~,
    )
  }
  let output = WireBytes::new(output_limit)
  output.append(b"ARROW1\x00\x00"[:])
  let blocks = output.write_batches(
    schema,
    batches,
    limits,
    allow_replacement=false,
  )
  output.write_eos()
  let footer = WireBytes::new(limits.max_metadata_bytes)
  footer.write_footer(schema, blocks, metadata, limits)
  output.finish_file(footer)
}

///|
fn WireBytes::finish_file(
  output : WireBytes,
  footer : WireBytes,
) -> Bytes raise @arrow.ArrowError {
  output.append_wire(footer)
  output.number(4, footer.bytes.length().to_int64())
  output.append(b"ARROW1"[:])
  Bytes::from_array(output.bytes[:])
}

///|
/// Encodes an IPC V5 File (Feather V2) with LZ4 frame compression per buffer.
/// Supports the scalar types of `write_file` except BinaryView and Utf8View,
/// as top-level fields, immediate elements of a top-level List or LargeList,
/// or immediate members of a top-level Struct or a Struct inside a top-level List.
/// Top-level Struct columns may also mix immediate List and LargeList members
/// of those scalar types with scalar members.
/// List and LargeList use normalized signed little-endian 32- and 64-bit
/// offsets respectively, with one zero offset for a zero-row batch.
/// Top-level FixedSizeList columns support immediate signed and unsigned
/// 8-, 16-, 32- and 64-bit integer elements and Float16, Float32 and Float64.
/// Top-level Map columns support Utf8 keys and the same scalar value types
/// as ordinary Map columns. The writer preserves keys_sorted and the entries,
/// key and value field definitions. Signed 32-bit Map offsets are rebased to zero.
/// Selected entries and keys must be physically non-null, including those
/// under null Map rows. Map and value validity are preserved independently.
/// Nonempty buffers are stored raw when a frame would not make them smaller.
/// Both the encoded File and its equivalent uncompressed File are limited
/// to 64 MiB. Staged compression buffers are bounded together with the bytes
/// already written.
pub fn write_file_lz4(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  metadata~ : ReadOnlyArray[@arrow.KeyValue] = [],
) -> Bytes raise @arrow.ArrowError {
  write_file_with_limits(
    schema,
    batches,
    metadata,
    ReadLimits::default(),
    lz4=true,
  )
}

///|
fn write_lz4_file(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
  output_limit : Int32,
) -> Bytes raise @arrow.ArrowError {
  for field in schema.fields {
    match field.data_type {
      FixedSizeList(_, _) => ()
      // The shared schema check validates the supported children and counts them.
      List({ data_type: Struct(_), .. }) | Struct(_) | Map(_, _) => ()
      List(element) | LargeList(element) =>
        ignore(write_type_tag(element.data_type))
      scalar => ignore(write_type_tag(scalar))
    }
  }
  check_writer_schema(
    schema,
    limits,
    allow_fixed_size_list=true,
    allow_large_list=true,
    allow_struct_large_list=true,
  )
  if 1L + batches.length().to_int64() > limits.max_messages.to_int64() {
    raise @arrow.LimitExceeded("IPC writer message limit")
  }
  let output = WireBytes::new(output_limit)
  output.append(b"ARROW1\x00\x00"[:])
  output.write_schema_frame(schema, limits)
  let footer = WireBytes::new(limits.max_metadata_bytes)
  let (_, records) = footer.prepare_footer(
    schema,
    0,
    batches.length(),
    metadata,
    limits,
  )
  let suffix = 8 + footer.bytes.length() + 10 // EOS, footer, trailer
  let mut logical_left = output_limit.to_int64() -
    output.bytes.length().to_int64() -
    suffix.to_int64()
  if logical_left < 0L {
    raise @arrow.LimitExceeded("IPC writer LZ4 logical File byte limit")
  }
  let budgets = []
  let mut minimum_wire = 0L
  for batch in batches {
    check_writer_batch(batch, schema, limits)
    let budget = preflight_lz4_batch(
      batch.columns,
      limits.max_body_bytes,
      limits.max_metadata_bytes,
    )
    // The ordinary File has the same header, schema, EOS and footer sizes.
    // Record metadata includes every FieldNode and Buffer, even empty ones.
    logical_left -= 8L + budget.raw_metadata() + budget.padded_raw
    if logical_left < 0L {
      raise @arrow.LimitExceeded("IPC writer LZ4 logical File byte limit")
    }
    minimum_wire += 8L + budget.wire_metadata() + budget.minimum_wire
    budgets.push(budget)
  }
  // Keep the already staged footer out of each batch's wire and workspace
  // budgets. Both builders refer to the same output prefix.
  let prefix = { ..output, limit: output_limit - suffix, }
  if minimum_wire > (prefix.limit - prefix.bytes.length()).to_int64() {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
  for index, batch in batches {
    let budget = budgets[index]
    let available = prefix.limit.to_int64() -
      prefix.bytes.length().to_int64() -
      8L -
      budget.wire_metadata()
    if available < 0L {
      raise @arrow.LimitExceeded("IPC writer byte limit")
    }
    let block = prefix.write_batch_frame(
      batch.columns,
      batch.num_rows,
      limits,
      body_limit=available.to_int().min(limits.max_body_bytes),
      lz4_budget=budget,
    )
    footer.put_block(records, index, block)
  }
  output.write_eos()
  output.finish_file(footer)
}
