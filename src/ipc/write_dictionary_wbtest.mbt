///|
test "writer dictionary helpers classify non-dictionary schemas cleanly" {
  let plain_schema = @arrow.Schema::new([@arrow.Field::new("x", Utf8)])
  assert_false(has_nested_writer_dictionaries(plain_schema))

  let struct_type : @arrow.DataType = Struct([
    @arrow.Field::new("n", Integer(Int64)),
  ])
  let list_struct_schema = @arrow.Schema::new([
    @arrow.Field::new("items", List(@arrow.Field::new("item", struct_type))),
  ])
  assert_false(has_nested_writer_dictionaries(list_struct_schema))
  let (fields, nested_ids) = writer_dictionary_fields(list_struct_schema)
  assert_eq(fields.length(), 0)
  assert_true(nested_ids.is_empty())
}

///|
test "preflight_stream_dictionary_batch enforces wire byte limits for record and dictionary frames" {
  let dict_type : @arrow.DataType = Dictionary(UInt8, Utf8, false)
  let schema = @arrow.Schema::new([@arrow.Field::new("cat", dict_type)])
  let dict_builder = @arrow.ArrayBuilder::new(Utf8)
  dict_builder.append(Some(@arrow.Scalar::Text("alpha")))
  let dict_values = dict_builder.finish()
  let col = @arrow.ArrayData::new(
    dict_type,
    1L,
    buffers=[@arrow.Buffer::new(b"\x00").view()],
    dictionary=dict_values,
  )
  let batch = @arrow.RecordBatch::new(schema, [col])
  let (fields, _) = writer_dictionary_fields(schema)
  let limits = ReadLimits::default()
  let record_size = preflight_batch_size(
    batch.columns,
    limits.max_metadata_bytes,
    limits.max_body_bytes,
    IPC_RECORD_METADATA_BASE,
  ).to_int()
  let dict_size = preflight_batch_size(
    [dict_values],
    limits.max_metadata_bytes,
    limits.max_body_bytes,
    IPC_DICTIONARY_METADATA_BASE,
  ).to_int()

  // With the dictionary already active (no pending dictionary frame), existing
  // bytes in output reduce remaining wire capacity so the record frame overflows.
  let tight_record = WireBytes::new(record_size + 7)
  ignore(tight_record.reserve(8))
  let active_same : Map[Int64, @arrow.ArrayData] = Map([
    (fields[0].id, dict_values),
  ])
  let record_err : Result[Array[WriterDictionaryField], @arrow.ArrowError] = Ok(
    tight_record.preflight_stream_dictionary_batch(
      batch,
      fields,
      active_same,
      limits,
      4L,
      allow_replacement=true,
    ),
  ) catch {
    err => Err(err)
  }
  assert_true(record_err is Err(LimitExceeded("IPC writer byte limit")))
  let active : Map[Int64, @arrow.ArrayData] = Map([])

  // Record frame fits, but adding the pending dictionary frame overflows wire capacity.
  let tight_dict = WireBytes::new(record_size + dict_size - 1)
  let dict_err : Result[Array[WriterDictionaryField], @arrow.ArrowError] = Ok(
    tight_dict.preflight_stream_dictionary_batch(
      batch,
      fields,
      active,
      limits,
      4L,
      allow_replacement=true,
    ),
  ) catch {
    err => Err(err)
  }
  assert_true(dict_err is Err(LimitExceeded("IPC writer byte limit")))
}
