///|
fn has_nested_writer_dictionaries(schema : @arrow.Schema) -> Bool {
  schema.fields
  .iter()
  .any(field => {
    match field.data_type {
      List({ data_type: Struct(members), .. }) =>
        members.iter().any(leaf => leaf.data_type is Dictionary(_, Utf8, _))
      _ => false
    }
  })
}

///|
fn has_int64_writer_dictionaries(schema : @arrow.Schema) -> Bool {
  schema.fields
  .iter()
  .any(field => field.data_type is Dictionary(_, Integer(Int64), _))
}

///|
priv struct WriterDictionaryField {
  id : Int64
  column : Int32
  leaf_index : Int32?
}

///|
fn WriterDictionaryField::values(
  self : WriterDictionaryField,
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
fn writer_dictionary_fields(
  schema : @arrow.Schema,
) -> (Array[WriterDictionaryField], Map[Int32, Map[Int32, Int64]]) {
  let fields = []
  let nested_ids = Map([])
  let mut next_id = schema.fields.length().to_int64()
  for column, field in schema.fields {
    match field.data_type {
      Dictionary(_, (Utf8 | Integer(Int64)), _) =>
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
// Reserve the complete record and its pending dictionary frames before
// validating logical values or building buffers for this batch.
fn WireBytes::preflight_stream_dictionary_batch(
  output : WireBytes,
  batch : @arrow.RecordBatch,
  fields : Array[WriterDictionaryField],
  active : Map[Int64, @arrow.ArrayData],
  limits : ReadLimits,
  messages_left : Int64,
  allow_replacement~ : Bool,
) -> Array[WriterDictionaryField] raise @arrow.ArrowError {
  let mut wire_left = (output.limit - output.bytes.length()).to_int64() -
    preflight_batch_size(
      batch.columns,
      limits.max_metadata_bytes,
      limits.max_body_bytes,
      IPC_RECORD_METADATA_BASE,
    )
  if wire_left < 0L {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
  let pending = []
  for field in fields {
    let values = field.values(batch)
    check_writer_dictionary_rows(values, limits)
    if writer_dictionary_changed(
        active.get(field.id),
        values,
        allow_replacement &&
        field.leaf_index is None &&
        values.data_type is (Utf8 | Integer(Int64)),
      ) {
      if pending.length().to_int64() >= messages_left {
        raise @arrow.LimitExceeded("IPC writer message limit")
      }
      wire_left -= preflight_batch_size(
        [values],
        limits.max_metadata_bytes,
        limits.max_body_bytes,
        IPC_DICTIONARY_METADATA_BASE,
      )
      if wire_left < 0L {
        raise @arrow.LimitExceeded("IPC writer byte limit")
      }
      pending.push(field)
    }
  }
  pending
}
