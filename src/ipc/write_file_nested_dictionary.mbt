///|
priv struct FileDictionaryField {
  id : Int64
  column : Int32
  leaf_index : Int32?
}

///|
fn FileDictionaryField::values(
  self : FileDictionaryField,
  batch : @arrow.RecordBatch,
) -> @arrow.ArrayData {
  let column = batch.columns[self.column]
  let leaf = match self.leaf_index {
    Some(index) => column.children[0].children[index]
    None => column
  }
  // A slice of the indices retains the entire attached dictionary. This
  // also applies to a zero-row batch or a List selecting no Struct slots.
  leaf.dictionary.unwrap()
}

///|
fn file_dictionary_fields(
  schema : @arrow.Schema,
) -> (Array[FileDictionaryField], Map[Int32, Map[Int32, Int64]]) {
  let fields = []
  let nested_ids = Map([])
  let mut next_id = schema.fields.length().to_int64()
  for column, field in schema.fields {
    match field.data_type {
      Dictionary(_, Utf8, _) =>
        fields.push({ id: column.to_int64(), column, leaf_index: None, })
      List({ data_type: Struct(members), .. }) => {
        let ids = Map([])
        for leaf_index, leaf in members {
          if leaf.data_type is Dictionary(_, Utf8, _) {
            ids[leaf_index] = next_id
            fields.push({ id: next_id, column, leaf_index: Some(leaf_index), })
            next_id += 1L
          }
        }
        if !ids.is_empty() {
          nested_ids[column] = ids
        }
      }
      _ => ()
    }
  }
  (fields, nested_ids)
}

///|
// A non-delta DictionaryBatch adds a 24-byte table (including alignment)
// before the same two vectors as ordinary record metadata.
const IPC_DICTIONARY_METADATA_BASE : Int64 = IPC_RECORD_METADATA_BASE + 24L

///|
fn write_file_nested_dictionaries(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  metadata : ReadOnlyArray[@arrow.KeyValue],
  limits : ReadLimits,
  output_limit : Int32,
) -> Bytes raise @arrow.ArrowError {
  check_writer_schema(schema, limits, file_nested_dictionaries=true)
  let (fields, nested_ids) = file_dictionary_fields(schema)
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
