///|
fn null_struct_batch(
  rows : Int64,
  leaves : Int32,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let leaf = @arrow.Field::new("leaf", Null)
  let kind : @arrow.DataType = Struct(ReadOnlyArray::makei(leaves, _ => leaf))
  let schema = @arrow.Schema::new([@arrow.Field::new("parent", kind)])
  let child = @arrow.ArrayData::new(Null, rows)
  @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(
      kind,
      rows,
      children=ReadOnlyArray::makei(leaves, _ => child),
    ),
  ])
}

///|
test "Struct counts emitted parent and child nodes, depth and values like the Reader" {
  let nested = null_struct_batch(2L, 2)
  let empty = null_struct_batch(2L, 0)
  let schema = @arrow.Schema::new([
    nested.schema.fields[0],
    empty.schema.fields[0],
    nested.schema.fields[0],
  ])
  let batch = @arrow.RecordBatch::new(schema, [
    nested.columns[0],
    empty.columns[0],
    nested.columns[0],
  ])
  let limits = {
    ..ReadLimits::default(),
    max_rows: 2L,
    max_fields: 7,
    max_depth: 2,
    max_values_per_batch: 14L,
  }
  let bytes = write_stream_with_limits(
    schema,
    [batch],
    limits,
    emit_deltas=false,
  )
  let decoded = read_stream(bytes, limits~)
  assert_eq(decoded.batches[0].num_rows, 2L)
  assert_eq(decoded.batches[0].columns[1].children.length(), 0)
  for
    tighter in [
      { ..limits, max_rows: 1L, },
      { ..limits, max_fields: 6, },
      { ..limits, max_depth: 1, },
      { ..limits, max_values_per_batch: 13L, },
    ] {
    assert_true(
      (Ok(write_stream_with_limits(schema, [batch], tighter, emit_deltas=false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(read_stream(bytes, limits=tighter)) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
  }

  let one_level = {
    ..limits,
    max_depth: 1,
    max_fields: 1,
    max_values_per_batch: 2L,
  }
  let bytes = write_stream_with_limits(
    empty.schema,
    [empty],
    one_level,
    emit_deltas=false,
  )
  assert_eq(read_stream(bytes, limits=one_level).batches[0].num_rows, 2L)
}

///|
test "Struct rejects overflowing values before encoding bufferless children" {
  let max_i64 = 9223372036854775807L
  let batch = null_struct_batch(max_i64 / 2L + 1L, 2)
  let limits = {
    ..ReadLimits::default(),
    max_rows: max_i64,
    max_values_per_batch: max_i64,
  }
  assert_true(
    (Ok(
      write_stream_with_limits(batch.schema, [batch], limits, emit_deltas=false),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded(_)),
  )
}

///|
test "Public Struct Writer and Reader enforce the same default field and value limits" {
  let defaults = ReadLimits::default()
  for
    batch in [
      null_struct_batch(0L, defaults.max_fields - 1),
      null_struct_batch(defaults.max_rows, 7),
    ] {
    let file = read_file(write_file(batch.schema, [batch]))
    let stream = read_stream(write_stream(batch.schema, [batch]))
    assert_eq(file.batches[0].num_rows, batch.num_rows)
    assert_eq(stream.batches[0].num_rows, batch.num_rows)
  }
  for
    batch in [
      null_struct_batch(0L, defaults.max_fields),
      null_struct_batch(defaults.max_rows, 8),
    ] {
    assert_true(
      (Ok(write_file(batch.schema, [batch])) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(write_stream(batch.schema, [batch])) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
  }
}

///|
test "File and Stream reject unsupported Struct child layouts at schema emission" {
  let leaf = @arrow.Field::new("leaf", Integer(Int8))
  let nested : Array[@arrow.DataType] = [
    List(@arrow.Field::new("inner", List(leaf))),
    List(@arrow.Field::new("inner", Struct([leaf]))),
    List(@arrow.Field::new("inner", Dictionary(UInt8, Utf8, false))),
    LargeList(@arrow.Field::new("inner", List(leaf))),
    LargeList(@arrow.Field::new("inner", Struct([leaf]))),
    LargeList(@arrow.Field::new("inner", Dictionary(UInt8, Utf8, false))),
    LargeList(@arrow.Field::new("inner", Utf8View)),
    LargeList(@arrow.Field::new("inner", BinaryView)),
    ListView(leaf),
    LargeListView(leaf),
    FixedSizeList(leaf, 1),
    Struct([leaf]),
    Struct([]),
    Union(Dense, [0], [leaf]),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Integer(Int8), nullable=false), leaf]),
        nullable=false,
      ),
      false,
    ),
    Dictionary(UInt8, Utf8, false),
    Utf8View,
    BinaryView,
  ]
  for kind in nested {
    let schema = @arrow.Schema::new([
      @arrow.Field::new("parent", Struct([@arrow.Field::new("child", kind)])),
    ])
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
  }
}
