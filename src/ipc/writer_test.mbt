///|
test "stream writer keeps ordered metadata, including explicit empty values" {
  let schema = @arrow.Schema::new([@arrow.Field::new("first", Null)], metadata=[
    { key: b"key", value: Some(b"value"), },
    { key: b"key", value: Some(b""), },
  ])
  let column = @arrow.ArrayData::new(Null, 4L)
  let batch = @arrow.RecordBatch::new(schema, [column])
  let result = @ipc.read_stream(@ipc.write_stream(schema, [batch]))
  assert_true(result.schema == schema)
  assert_eq(result.batches.length(), 1)
  assert_eq(result.batches[0].num_rows, 4L)
  assert_true(result.batches[0].columns[0].is_logically_null(3L))
}

///|
test "stream writer rejects metadata with an absent value" {
  let entries : ReadOnlyArray[@arrow.KeyValue] = [{ key: b"key", value: None, }]
  for
    schema in [
      @arrow.Schema::new([], metadata=entries),
      @arrow.Schema::new([@arrow.Field::new("field", Utf8, metadata=entries)]),
    ] {
    let rejected = try {
      ignore(@ipc.write_stream(schema, []))
      false
    } catch {
      Unsupported("IPC writer requires metadata values") => true
      _ => false
    }
    assert_true(rejected)
  }
}

///|
test "stream writer distinguishes zero columns from zero rows" {
  let schema = @arrow.Schema::new([])
  let zero = @arrow.RecordBatch::new(schema, [])
  let three = @arrow.RecordBatch::new(schema, [], num_rows=3L)
  let result = @ipc.read_stream(@ipc.write_stream(schema, [zero, three]))
  assert_true(result.schema.fields.is_empty())
  assert_eq(result.batches.length(), 2)
  assert_eq(result.batches[0].num_rows, 0L)
  assert_eq(result.batches[1].num_rows, 3L)
}

///|
test "stream writer rejects unsupported schemas and mismatched batches" {
  let unsupported = @arrow.Schema::new([
    @arrow.Field::new("encoded", Dictionary(Int8, Utf8View, false)),
  ])
  let failure = try {
    ignore(@ipc.write_stream(unsupported, []))
    false
  } catch {
    Unsupported(_) => true
    _ => false
  }
  assert_true(failure)
  let schema = @arrow.Schema::new([])
  let different = @arrow.Schema::new([], metadata=[{ key: b"k", value: None, }])
  let mismatch = try {
    ignore(@ipc.write_stream(schema, [@arrow.RecordBatch::new(different, [])]))
    false
  } catch {
    Invalid(_) => true
    _ => false
  }
  assert_true(mismatch)
}

///|
test "stream writer rejects out-of-policy record batch lengths" {
  let schema = @arrow.Schema::new([])
  let batch = @arrow.RecordBatch::new(schema, [], num_rows=1000001L)
  let limited = try {
    ignore(@ipc.write_stream(schema, [batch]))
    false
  } catch {
    LimitExceeded(_) => true
    _ => false
  }
  assert_true(limited)
}

///|
test "file writer retains footer metadata and indexes zero-column batches" {
  let schema = @arrow.Schema::new([], metadata=[
    { key: b"schema", value: Some(b"meta"), },
  ])
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"separate", value: Some(b"file"), },
    { key: b"separate", value: Some(b""), },
  ]
  let data = @ipc.write_file(
    schema,
    [
      @arrow.RecordBatch::new(schema, [], num_rows=3L),
      @arrow.RecordBatch::new(schema, []),
      @arrow.RecordBatch::new(schema, [], num_rows=2L),
    ],
    metadata~,
  )
  let reader = @ipc.FileReader::new(@arrow.Buffer::new(data).view())
  assert_true(reader.schema == schema)
  assert_true(reader.metadata == metadata)
  assert_eq(reader.num_batches(), 3)
  assert_eq(reader.get_batch(2).num_rows, 2L)
  assert_eq(reader.get_batch(0).num_rows, 3L)
  assert_eq(reader.get_batch(1).num_rows, 0L)
}

///|
test "file and stream writers reject values invalid for their fixed-width layout" {
  let schema = @arrow.Schema::new([@arrow.Field::new("date", Date64)])
  let bad = @arrow.ArrayData::new(Date64, 1L, buffers=[
    @arrow.Buffer::new(b"\x01\x00\x00\x00\x00\x00\x00\x00").view(),
  ])
  let batch = @arrow.RecordBatch::new(schema, [bad])
  for file in [false, true] {
    let rejected = try {
      if file {
        ignore(@ipc.write_file(schema, [batch]))
      } else {
        ignore(@ipc.write_stream(schema, [batch]))
      }
      false
    } catch {
      Invalid(_) => true
      _ => false
    }
    assert_true(rejected)
  }
}
