///|
fn WireBytes::write_block_vector(
  self : WireBytes,
  blocks : Array[WrittenBlock],
) -> Int32 raise @arrow.ArrowError {
  let vector = self.vector(blocks.length(), 24, 8)
  for index, block in blocks {
    let pos = vector + 4 + index * 24
    self.put(pos, 8, block.offset)
    self.put(pos + 8, 4, block.metadata_size)
    self.put(pos + 16, 8, block.body_size)
  }
  vector
}

///|
fn WireBytes::write_footer(
  self : WireBytes,
  schema : @arrow.Schema,
  blocks : WrittenBlocks,
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
) -> Unit raise @arrow.ArrowError {
  ignore(self.reserve(4))
  let footer = self.table([
    2,
    4,
    if blocks.dictionaries.is_empty() {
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
  let schema_pos = self.write_schema(schema, limits)
  self.link(footer.slots[1], schema_pos)
  if !blocks.dictionaries.is_empty() {
    let dictionaries = self.write_block_vector(blocks.dictionaries)
    self.link(footer.slots[2], dictionaries)
  }
  let records = self.write_block_vector(blocks.records)
  self.link(footer.slots[3], records)
  if !metadata.is_empty() {
    let metadata_pos = self.write_metadata(metadata, limits.max_fields)
    self.link(footer.slots[4], metadata_pos)
  }
  self.align(8)
}

///|
/// Encodes a non-compressed IPC V5 File with footer-indexed record batches.
/// Supports the same basic column types and limits as `write_stream`.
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
  let output = WireBytes::new(output_limit)
  let logical_budget = if lz4 {
    Some({ remaining: output_limit.to_int64(), })
  } else {
    None
  }
  output.append(b"ARROW1\x00\x00"[:])
  let blocks = output.write_batches(
    schema,
    batches,
    limits,
    allow_replacement=false,
    logical_budget?,
  )
  output.write_eos()
  let footer = WireBytes::new(limits.max_metadata_bytes)
  footer.write_footer(schema, blocks, metadata, limits)
  if logical_budget is Some(budget) {
    // EOS (8 bytes), the footer, and the trailer (10 bytes) have identical
    // sizes in the uncompressed File.
    budget.charge(8L + footer.bytes.length().to_int64() + 10L)
  }
  output.append_wire(footer)
  output.number(4, footer.bytes.length().to_int64())
  output.append(b"ARROW1"[:])
  Bytes::from_array(output.bytes[:])
}

///|
/// Encodes an IPC V5 File (Feather V2) with LZ4 frame compression per buffer.
/// Supports the top-level scalar types of `write_file`. Nonempty buffers
/// are stored raw when a frame would not make them smaller.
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
