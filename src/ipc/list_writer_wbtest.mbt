///|
test "List writer slices physical buffers in child-logical coordinates" {
  let child = @arrow.Field::new("element", Integer(Int8), metadata=[
    { key: b"duplicate", value: Some(b"a"), },
    { key: b"duplicate", value: Some(b""), },
  ])
  let kind : @arrow.DataType = List(child)
  let schema = @arrow.Schema::new([@arrow.Field::new("list", kind)])
  let values = @arrow.ArrayData::new(
    child.data_type,
    8L,
    offset=1L,
    buffers=[@arrow.Buffer::new(b"XPAqCDZSY").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\xf7\x01").view(), 9L),
  )
  let parent = @arrow.ArrayData::new(
    kind,
    6L,
    buffers=[
      @arrow.Buffer::new(
        b"\x01\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00",
      ).view(),
    ],
    children=[values],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x3b").view(), 6L),
  )
  let batch = @arrow.RecordBatch::new(schema, [parent])
  let window = batch.slice(1L, 4L)
  let empty = batch.slice(3L, 0L)
  let no_offsets = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 0L, buffers=[@arrow.Buffer::new(b"").view()], children=[
      values,
    ]),
  ])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [window, empty, no_offsets]
  for file in [false, true] {
    let decoded = if file {
      let bytes = write_file(schema, batches)
      let reader = FileReader::new(@arrow.Buffer::new(bytes).view())
      assert_true(reader.schema == schema)
      ReadOnlyArray::makei(reader.num_batches(), i => reader.get_batch(i))
    } else {
      let result = read_stream(write_stream(schema, batches))
      assert_true(result.schema == schema)
      result.batches
    }
    let list = decoded[0].columns[0]
    assert_eq(list.length, 4L)
    assert_eq(list.offset, 0L)
    assert_true(list.is_physically_null(1L))
    assert_false(list.is_physically_null(2L))
    assert_true(
      list.buffers[0].as_bytes_view() ==
      b"\x00\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x03\x00\x00\x00\x04\x00\x00\x00"[:],
    )
    let selected = list.children[0]
    assert_eq(selected.length, 4L)
    assert_eq(selected.offset, 0L)
    assert_true(selected.buffers[0].as_bytes_view() == b"qCDZ"[:])
    assert_true(selected.is_physically_null(0L))
    assert_false(selected.is_physically_null(1L))
    for i in 1..<=2 {
      let list = decoded[i].columns[0]
      assert_eq(list.length, 0L)
      assert_true(list.buffers[0].as_bytes_view() == b"\x00\x00\x00\x00"[:])
      assert_eq(list.children[0].length, 0L)
    }
  }
}

///|
test "List writer charges schema children and emitted values to Reader limits" {
  let leaf = @arrow.Field::new("leaf", Null)
  let kind : @arrow.DataType = List(leaf)
  let field = @arrow.Field::new("list", kind)
  let schema = @arrow.Schema::new([field, field])
  let child = @arrow.ArrayData::new(Null, 10000000L)
  let list = @arrow.ArrayData::new(
    kind,
    1L,
    buffers=[@arrow.Buffer::new(b"\x03\x00\x00\x00\x05\x00\x00\x00").view()],
    children=[child],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x00").view(), 1L),
  )
  let batch = @arrow.RecordBatch::new(schema, [list, list])
  // Two parent rows plus four selected child slots (including hidden slots).
  let limits = {
    ..ReadLimits::default(),
    max_rows: 1L,
    max_values_per_batch: 6L,
    max_fields: 4,
    max_depth: 2,
  }
  let bytes = write_stream_with_limits(
    schema,
    [batch],
    limits,
    emit_deltas=false,
  )
  let stream = read_stream(bytes, limits~)
  assert_eq(stream.batches[0].columns[1].children[0].length, 2L)
  for
    tighter in [
      { ..limits, max_values_per_batch: 5L, },
      { ..limits, max_fields: 3, },
      { ..limits, max_depth: 1, },
    ] {
    let rejected = Ok(
      write_stream_with_limits(schema, [batch], tighter, emit_deltas=false),
    ) catch {
      error => Err(error)
    }
    assert_true(rejected is Err(LimitExceeded(_)))
  }
}

///|
test "File and Stream reject out-of-scope List and other nested types at schema emission" {
  let leaf = @arrow.Field::new("leaf", Integer(Int8))
  let nested : Array[@arrow.DataType] = [
    List(leaf),
    LargeList(leaf),
    ListView(leaf),
    LargeListView(leaf),
    FixedSizeList(leaf, 2),
    Union(Dense, [0], [leaf]),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([
          @arrow.Field::new("key", Integer(Int8), nullable=false),
          @arrow.Field::new("value", Integer(Int8)),
        ]),
        nullable=false,
      ),
      false,
    ),
    Dictionary(UInt8, Integer(Int64), false),
    Utf8View,
    BinaryView,
  ]
  for leaf_type in nested {
    let kind = @arrow.List(@arrow.Field::new("child", leaf_type))
    let schema = @arrow.Schema::new([@arrow.Field::new("outer", kind)])
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
    // The Int8 FixedSizeList is supported only as a top-level column.
    if leaf_type != FixedSizeList(leaf, 2) &&
      !(leaf_type is (List(_) | Dictionary(_, _, _) | Utf8View | BinaryView)) {
      let schema = @arrow.Schema::new([@arrow.Field::new("outer", leaf_type)])
      assert_true(
        (Ok(write_stream(schema, [])) catch { error => Err(error) })
        is Err(Unsupported(_)),
      )
      assert_true(
        (Ok(write_file(schema, [])) catch { error => Err(error) })
        is Err(Unsupported(_)),
      )
    }
  }
}
