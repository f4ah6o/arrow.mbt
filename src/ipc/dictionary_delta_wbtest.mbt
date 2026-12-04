///|
fn delta_test_schema(
  fields~ : Int32 = 1,
) -> @arrow.Schema raise @arrow.ArrowError {
  @arrow.Schema::new(
    ReadOnlyArray::makei(fields, index => {
      @arrow.Field::new("cat\{index}", Dictionary(Int8, Utf8, true))
    }),
  )
}

///|
fn delta_test_stream(
  schema : @arrow.Schema,
) -> WireBytes raise @arrow.ArrowError {
  let output = new_ipc_output()
  ignore(
    output.write_batches(
      schema,
      [],
      ReadLimits::default(),
      allow_replacement=true,
    ),
  )
  output
}

///|
fn delta_test_values(
  values : ArrayView[String?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let builder = @arrow.ArrayBuilder::new(Utf8)
  for value in values {
    builder.append(value.map(text => @arrow.Text(text)))
  }
  builder.finish()
}

///|
fn WireBytes::delta_test_frame(
  self : WireBytes,
  id : Int64,
  values : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  let data : WriteBatch = {
    body: WireBytes::new(1024),
    nodes: [],
    buffers: [],
    variadic_counts: [],
  }
  data.column(values)
  let metadata = WireBytes::new(1024)
  let message = metadata.write_message(2L, data.body.bytes.length().to_int64())
  let dictionary = metadata.table([8, 4, 1])
  metadata.link(message.slots[2], dictionary.pos)
  metadata.put(dictionary.slots[0], 8, id)
  metadata.put(dictionary.slots[2], 1, 1L)
  let batch = metadata.write_record_batch(data, values.length)
  metadata.link(dictionary.slots[1], batch)
  self.write_frame(metadata)
  self.append_wire(data.body)
}

///|
fn WireBytes::delta_test_full(
  self : WireBytes,
  id : Int64,
  values : @arrow.ArrayData,
) -> Unit raise @arrow.ArrowError {
  ignore(
    self.write_batch_frame(
      [values],
      values.length,
      ReadLimits::default(),
      dictionary_id=id,
    ),
  )
}

///|
fn WireBytes::delta_test_record(
  self : WireBytes,
  values : @arrow.ArrayData,
  indices : Bytes,
) -> WrittenBlock raise @arrow.ArrowError {
  let column = @arrow.ArrayData::new(
    Dictionary(Int8, Utf8, true),
    indices.length().to_int64(),
    dictionary=values,
    buffers=[@arrow.Buffer::new(indices).view()],
  )
  self.write_batch_frame([column], column.length, ReadLimits::default())
}

///|
test "Utf8 dictionary delta appends logical values and validates a zero-row frame" {
  let schema = delta_test_schema()
  let output = delta_test_stream(schema)
  let base = delta_test_values([Some("a"), None, Some("")])
  let added = delta_test_values([Some("日本語"), Some("a"), None])
  let combined = delta_test_values([
    Some("a"),
    None,
    Some(""),
    Some("日本語"),
    Some("a"),
    None,
  ])
  output.delta_test_full(0L, base)
  ignore(output.delta_test_record(base, b"\x02\x00"))
  output.delta_test_frame(0L, added)
  ignore(output.delta_test_record(combined, b"\x03\x01\x05\x04\x00\x02"))
  output.delta_test_frame(0L, delta_test_values([]))
  ignore(output.delta_test_record(combined, b"\x04"))
  output.write_eos()
  // Exactly two writes per byte: 28 offsets + 11 data + 1 validity.
  let limits = { ..ReadLimits::default(), max_body_bytes: 80, }
  let input = @arrow.Buffer::new(Bytes::from_array(output.bytes[:])).view()
  let reader = StreamReader::new(input, limits~)
  let first = reader.next().unwrap()
  let second = reader.next().unwrap()
  assert_eq(reader.dictionary_copy_bytes_left, 0L)
  let third = reader.next().unwrap()
  assert_eq(reader.dictionary_copy_bytes_left, 0L)
  assert_true(reader.next() is None)
  assert_eq(reader.schema, schema)
  assert_true(same_dictionary(first.columns[0].dictionary.unwrap(), base))
  assert_true(same_dictionary(second.columns[0].dictionary.unwrap(), combined))
  assert_true(same_dictionary(third.columns[0].dictionary.unwrap(), combined))
  assert_true(
    second.columns[0].buffers[0].as_bytes_view() ==
    b"\x03\x01\x05\x04\x00\x02"[:],
  )
}

///|
test "dictionary delta enforces combined rows, normalized bytes and cumulative copies" {
  let output = delta_test_stream(delta_test_schema())
  let value = delta_test_values([Some("abcdefgh")])
  output.delta_test_full(0L, value)
  output.delta_test_frame(0L, value)
  output.delta_test_frame(0L, value)
  output.write_eos()
  let input = Bytes::from_array(output.bytes[:])
  // Merges cost 2 * (12 + 16) and 2 * (16 + 24) bytes.
  let limits = {
    ..ReadLimits::default(),
    max_rows: 3L,
    max_values_per_batch: 3L,
    max_body_bytes: 136,
  }
  ignore(read_stream(input, limits~))
  for
    (limited, reason) in [
      ({ ..limits, max_rows: 2L, }, "IPC dictionary delta row or value limit"),
      (
        { ..limits, max_values_per_batch: 2L, },
        "IPC dictionary delta row or value limit",
      ),
      (
        { ..limits, max_body_bytes: 27, },
        "IPC dictionary delta normalized byte limit",
      ),
      (
        { ..limits, max_body_bytes: 135, },
        "IPC stream dictionary delta copy limit",
      ),
      ({ ..limits, max_body_bytes: 15, }, "IPC body size"),
      ({ ..limits, max_messages: 3, }, "IPC message limit"),
    ] {
    let result = Ok(read_stream(input, limits=limited)) catch {
      error => Err(error)
    }
    assert_true(result is Err(LimitExceeded(actual)) && actual == reason)
  }
}

///|
test "dictionary copy budget spans IDs and full replacements" {
  let output = delta_test_stream(delta_test_schema(fields=2))
  let value = delta_test_values([Some("abcdefgh")])
  output.delta_test_full(0L, value)
  output.delta_test_full(1L, value)
  output.delta_test_frame(0L, value)
  output.delta_test_full(0L, value)
  output.delta_test_frame(1L, value)
  output.delta_test_frame(0L, value)
  output.write_eos()
  let input = Bytes::from_array(output.bytes[:])
  let limits = { ..ReadLimits::default(), max_body_bytes: 168, }
  ignore(read_stream(input, limits~))
  let result = Ok(read_stream(input, limits={ ..limits, max_body_bytes: 167, })) catch {
    error => Err(error)
  }
  assert_true(
    result is Err(LimitExceeded("IPC stream dictionary delta copy limit")),
  )
}

///|
test "top-level fields sharing an ID see the same appended dictionary" {
  let output = delta_test_stream(delta_test_schema(fields=2))
  let limits = ReadLimits::default()
  let schema = frame_at(
      @arrow.Buffer::new(Bytes::from_array(output.bytes[:])).view(),
      0,
      limits,
    ).unwrap().header
  let second = schema.vector(1, 4, limits.max_fields).table(1)
  let id = second.required_table(4).slot(0, 8).unwrap()
  output.put(schema.data.offset + id, 8, 0L)
  let base = delta_test_values([Some("a")])
  let tail = delta_test_values([Some("b")])
  let expected = delta_test_values([Some("a"), Some("b")])
  output.delta_test_full(0L, base)
  output.delta_test_frame(0L, tail)
  let columns = ReadOnlyArray::makei(2, i => {
    @arrow.ArrayData::new(
      Dictionary(Int8, Utf8, true),
      1L,
      buffers=[@arrow.Buffer::new(Bytes::makei(1, _ => i.to_byte())).view()],
      dictionary=expected,
    )
  })
  ignore(output.write_batch_frame(columns, 1L, limits))
  output.write_eos()
  let batch = read_stream(Bytes::from_array(output.bytes[:])).batches[0]
  for i, column in batch.columns {
    assert_eq(column.buffers[0].get(0), Some(i.to_byte()))
    assert_true(same_dictionary(column.dictionary.unwrap(), expected))
  }
}

///|
test "combined dictionary row check does not overflow Int64" {
  let output = delta_test_stream(delta_test_schema())
  let value = delta_test_values([Some("a")])
  output.delta_test_full(0L, value)
  let delta_offset = output.bytes.length()
  output.delta_test_frame(0L, value)
  output.write_eos()
  let max_rows = 9223372036854775807L
  let limits = {
    ..ReadLimits::default(),
    max_rows,
    max_values_per_batch: max_rows,
  }
  let frame = frame_at(
    @arrow.Buffer::new(Bytes::from_array(output.bytes[:])).view(),
    delta_offset,
    limits,
  ).unwrap()
  let batch = frame.header.required_table(1)
  output.put(batch.data.offset + batch.slot(0, 8).unwrap(), 8, max_rows)
  let result = Ok(read_stream(Bytes::from_array(output.bytes[:]), limits~)) catch {
    error => Err(error)
  }
  assert_true(
    result is Err(LimitExceeded("IPC dictionary delta row or value limit")),
  )
}

///|
test "dictionary delta requires a base and record indices within the combined dictionary" {
  let schema = delta_test_schema()
  let one = delta_test_values([Some("a")])
  let two = delta_test_values([Some("a"), Some("b")])
  let missing = delta_test_stream(schema)
  // An empty record can use an inferred empty dictionary. It is no base.
  ignore(missing.delta_test_record(one, b""))
  missing.delta_test_frame(0L, one)
  missing.write_eos()
  let result = Ok(read_stream(Bytes::from_array(missing.bytes[:]))) catch {
    error => Err(error)
  }
  assert_true(result is Err(Invalid("missing IPC dictionary base for delta")))

  for index in [b'\x02', b'\xff'] {
    let output = delta_test_stream(schema)
    output.delta_test_full(0L, one)
    output.delta_test_frame(0L, one)
    // Build an ordinary record frame, then set an index outside [0, 2).
    let record = output.delta_test_record(two, b"\x01")
    output.bytes[(record.offset + record.metadata_size).to_int()] = index
    output.write_eos()
    let result = Ok(read_stream(Bytes::from_array(output.bytes[:]))) catch {
      error => Err(error)
    }
    assert_true(result is Err(Invalid("dictionary index outside its values")))
  }
}
