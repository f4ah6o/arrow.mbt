///|
fn list_struct_limit_batch(
  selected : Int32,
  leaves : Int32,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let records = null_struct_batch(selected.to_int64() + 2L, leaves)
  let kind : @arrow.DataType = List(records.schema.fields[0])
  let schema = @arrow.Schema::new([@arrow.Field::new("items", kind)])
  let offsets = WireBytes::new(8)
  offsets.number(4, 1L)
  offsets.number(4, selected.to_int64() + 1L)
  let buffer = @arrow.Buffer::new(Bytes::from_array(offsets.bytes[:])).view()
  @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(
      kind,
      1L,
      validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x00").view(), 1L),
      buffers=[buffer],
      children=records.columns,
    ),
  ])
}

///|
test "List of Struct charges selected Struct and leaf values and schema nodes" {
  let batch = list_struct_limit_batch(3, 2)
  let schema = @arrow.Schema::new([
    batch.schema.fields[0],
    batch.schema.fields[0],
  ])
  let batch = @arrow.RecordBatch::new(schema, [
    batch.columns[0],
    batch.columns[0],
  ])
  let limits = {
    ..ReadLimits::default(),
    max_depth: 3,
    max_fields: 8,
    max_rows: 1L,
    max_values_per_batch: 20L,
    max_body_bytes: 32,
  }
  let bytes = write_stream_with_limits(
    schema,
    [batch],
    limits,
    emit_deltas=false,
  )
  let stream = read_stream(bytes, limits~)
  assert_eq(stream.batches[0].columns[1].children[0].length, 3L)
  for
    tighter in [
      { ..limits, max_fields: 7, },
      { ..limits, max_depth: 2, },
      { ..limits, max_rows: 0L, },
      { ..limits, max_values_per_batch: 19L, },
      { ..limits, max_body_bytes: 31, },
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

  let empty = list_struct_limit_batch(1, 0)
  let two_levels = { ..limits, max_depth: 2, max_fields: 2, }
  let bytes = write_stream_with_limits(
    empty.schema,
    [empty],
    two_levels,
    emit_deltas=false,
  )
  let records = read_stream(bytes, limits=two_levels).batches[0].columns[0].children[0]
  assert_eq(records.length, 1L)
  assert_eq(records.children.length(), 0)
}

///|
test "List of Struct rejects body, metadata and combined frame bounds before emission" {
  let batch = list_struct_limit_batch(3, 2)
  // Four FieldNodes and three buffer descriptors. The two List
  // buffers occupy eight bytes each with padding. The Struct omits its
  // validity payload and the Null leaves only emit their nodes.
  let limits = {
    ..ReadLimits::default(),
    max_metadata_bytes: 208,
    max_body_bytes: 16,
  }
  let output = WireBytes::new(232)
  let block = output.write_batch_frame(batch.columns, 1L, limits)
  assert_eq(block.metadata_size, 216L)
  assert_eq(block.body_size, 16L)
  for
    tighter in [
      { ..limits, max_metadata_bytes: 207, },
      { ..limits, max_body_bytes: 15, },
    ] {
    let output = WireBytes::new(232)
    assert_true(
      (Ok(output.write_batch_frame(batch.columns, 1L, tighter)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_eq(output.bytes.length(), 0)
  }
  let output = WireBytes::new(232)
  assert_true(
    (Ok(output.write_batch_frame(batch.columns, 1L, limits, body_limit=15)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer batch body or buffer limit")),
  )
  assert_eq(output.bytes.length(), 0)
  let output = WireBytes::new(231)
  assert_true(
    (Ok(output.write_batch_frame(batch.columns, 1L, limits)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded(_)),
  )
  assert_eq(output.bytes.length(), 0)
}

///|
test "Public File and Stream enforce default List of Struct field and value bounds" {
  let limits = ReadLimits::default()
  for
    batch in [
      list_struct_limit_batch(0, limits.max_fields - 2),
      list_struct_limit_batch(3999999, 1),
    ] {
    assert_eq(
      read_file(write_file(batch.schema, [batch])).batches[0].num_rows,
      1L,
    )
    assert_eq(
      read_stream(write_stream(batch.schema, [batch])).batches[0].num_rows,
      1L,
    )
  }
  for
    batch in [
      list_struct_limit_batch(0, limits.max_fields - 1),
      list_struct_limit_batch(4000000, 1),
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
test "File and Stream refuse non-scalar leaves under List of Struct" {
  let leaf = @arrow.Field::new("leaf", Integer(Int8))
  let unsupported : Array[@arrow.DataType] = [
    Struct([]),
    List(leaf),
    LargeList(leaf),
    ListView(leaf),
    LargeListView(leaf),
    FixedSizeList(leaf, 1),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Utf8, nullable=false), leaf]),
        nullable=false,
      ),
      false,
    ),
    Union(Dense, [0], [leaf]),
    Dictionary(UInt8, Binary, false),
    Utf8View,
    BinaryView,
  ]
  for kind in unsupported {
    let element = @arrow.Field::new(
      "element",
      Struct([@arrow.Field::new("child", kind)]),
    )
    let schema = @arrow.Schema::new([@arrow.Field::new("items", List(element))])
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
