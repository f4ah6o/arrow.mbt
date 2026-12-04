///|
fn write_file_preflighted(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
  output_limit : Int32,
  nested_dictionaries~ : Bool,
) -> Bytes raise @arrow.ArrowError {
  check_writer_schema(
    schema,
    limits,
    nested_dictionaries~,
    allow_fixed_size_list=true,
  )
  let (fields, nested_ids) = writer_dictionary_fields(schema)
  let dictionary_count = if batches.is_empty() { 0 } else { fields.length() }
  if 1L + batches.length().to_int64() + dictionary_count.to_int64() >
    limits.max_messages.to_int64() {
    raise @arrow.LimitExceeded("IPC writer message limit")
  }
  let output = WireBytes::new(output_limit)
  output.append(b"ARROW1\x00\x00"[:])
  output.write_schema_frame(schema, limits, nested_ids~)
  let footer = WireBytes::new(limits.max_metadata_bytes)
  let (dictionaries, records) = footer.prepare_footer(
    schema,
    dictionary_count,
    batches.length(),
    metadata,
    limits,
    nested_ids~,
  )
  let suffix = 8 + footer.bytes.length() + 10 // EOS, footer, trailer
  let mut wire_left = output_limit.to_int64() -
    output.bytes.length().to_int64() -
    suffix.to_int64()
  if wire_left < 0L {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
  let snapshots : Array[@arrow.ArrayData] = []
  for batch in batches {
    check_writer_batch(batch, schema, limits, validate_values=false)
    for index, field in fields {
      let values = field.values(batch)
      if writer_dictionary_changed(snapshots.get(index), values, false) {
        check_writer_dictionary_rows(values, limits)
        wire_left -= preflight_batch_size(
          [values],
          limits.max_metadata_bytes,
          limits.max_body_bytes,
          IPC_DICTIONARY_METADATA_BASE,
        )
        if wire_left < 0L {
          raise @arrow.LimitExceeded("IPC writer byte limit")
        }
        snapshots.push(values)
      }
    }
    wire_left -= preflight_batch_size(
      batch.columns,
      limits.max_metadata_bytes,
      limits.max_body_bytes,
      IPC_RECORD_METADATA_BASE,
    )
    if wire_left < 0L {
      raise @arrow.LimitExceeded("IPC writer byte limit")
    }
    batch.validate_full()
  }

  let prefix = { ..output, limit: output_limit - suffix, }
  for index, values in snapshots {
    let block = prefix.write_batch_frame(
      [values],
      values.length,
      limits,
      dictionary_id=fields[index].id,
      body_limit=limits.max_body_bytes,
      preflighted=true,
    )
    footer.put_block(dictionaries, index, block)
  }
  for index, batch in batches {
    let block = prefix.write_batch_frame(
      batch.columns,
      batch.num_rows,
      limits,
      body_limit=limits.max_body_bytes,
      preflighted=true,
    )
    footer.put_block(records, index, block)
  }
  output.write_eos()
  output.finish_file(footer)
}
