///|
test "List writer slices physical buffers in child-logical coordinates" {
  check_scalar_list_writer_slice(4)
}

///|
test "LargeList writer slices physical buffers in child-logical coordinates" {
  check_scalar_list_writer_slice(8)
}

///|
fn check_scalar_list_writer_slice(width : Int32) -> Unit raise {
  let child = @arrow.Field::new("element", Integer(Int8), metadata=[
    { key: b"duplicate", value: Some(b"a"), },
    { key: b"duplicate", value: Some(b""), },
  ])
  let kind : @arrow.DataType = if width == 8 {
    LargeList(child)
  } else {
    List(child)
  }
  let offsets = WireBytes::new(56)
  for offset in [1L, 2L, 3L, 5L, 5L, 6L, 7L] {
    offsets.number(width, offset)
  }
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
    buffers=[@arrow.Buffer::new(Bytes::from_array(offsets.bytes[:])).view()],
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
  for (file, lz4) in [(false, false), (true, false), (true, true)] {
    let decoded = if file {
      let bytes = if lz4 {
        write_file_lz4(schema, batches)
      } else {
        write_file(schema, batches)
      }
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
    let expected = if width == 8 {
      b"\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x04\x00\x00\x00\x00\x00\x00\x00"
    } else {
      b"\x00\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x03\x00\x00\x00\x04\x00\x00\x00"
    }
    assert_true(list.buffers[0].as_bytes_view() == expected[:])
    assert_true(list.validity.unwrap().buffer().as_bytes_view() == b"\x0d"[:])
    let selected = list.children[0]
    assert_eq(selected.length, 4L)
    assert_eq(selected.offset, 0L)
    assert_true(selected.buffers[0].as_bytes_view() == b"qCDZ"[:])
    assert_true(
      selected.validity.unwrap().buffer().as_bytes_view() == b"\x0e"[:],
    )
    assert_true(selected.is_physically_null(0L))
    assert_false(selected.is_physically_null(1L))
    for i in 1..<=2 {
      let list = decoded[i].columns[0]
      assert_eq(list.length, 0L)
      assert_true(list.buffers[0].as_bytes_view() == expected[:width])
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
      !(leaf_type
      is (List(_) | LargeList(_) | Dictionary(_, _, _) | Utf8View | BinaryView)) {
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

///|
test "LargeList writer retains Int64 child ranges and enforces exact body and value limits" {
  let kind : @arrow.DataType = LargeList(@arrow.Field::new("leaf", Null))
  let schema = @arrow.Schema::new([@arrow.Field::new("list", kind)])
  // A bufferless Null child lets the offsets cross 32 bits without allocating
  // a large array. Select 2^32 + 1 slots starting at 2^32 - 1.
  let child = @arrow.ArrayData::new(Null, 8589934592L)
  let column = @arrow.ArrayData::new(
    kind,
    1L,
    buffers=[
      @arrow.Buffer::new(
        b"\xff\xff\xff\xff\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00",
      ).view(),
    ],
    children=[child],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x00").view(), 1L),
  )
  let batch = @arrow.RecordBatch::new(schema, [column])
  let limits = {
    ..ReadLimits::default(),
    max_rows: 1L,
    max_fields: 2,
    max_depth: 2,
    max_body_bytes: 24, // padded parent validity and two Int64 offsets
    max_values_per_batch: 4294967298L, // parent plus hidden child slots
  }
  for (file, lz4) in [(false, false), (true, false), (true, true)] {
    // The LZ4 body adds an eight-byte raw prefix to each nonempty buffer.
    let limits = if lz4 { { ..limits, max_body_bytes: 40, } } else { limits }
    let write = fn(
      limits : ReadLimits,
      output_limit : Int32,
    ) -> Bytes raise @arrow.ArrowError {
      if file {
        write_file_with_limits(schema, [batch], [], limits, lz4~, output_limit~)
      } else {
        write_stream_with_limits(schema, [batch], limits, emit_deltas=false)
      }
    }
    let bytes = write(limits, IPC_WRITE_MAX_BYTES)
    if lz4 {
      let output_limit = bytes.length()
      assert_eq(write(limits, output_limit), bytes)
      assert_true(
        (Ok(write(limits, output_limit - 1)) catch { error => Err(error) })
        is Err(LimitExceeded("IPC writer byte limit")),
      )
    }
    let data = if file {
      read_file(bytes, limits~)
    } else {
      read_stream(bytes, limits~)
    }
    let list = data.batches[0].columns[0]
    assert_true(list.is_physically_null(0L))
    assert_eq(list.children[0].length, 4294967297L)
    assert_true(list.children[0].buffers.is_empty())
    assert_true(
      list.buffers[0].as_bytes_view() ==
      b"\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00"[:],
    )
    for
      tighter in [
        { ..limits, max_body_bytes: limits.max_body_bytes - 1, },
        { ..limits, max_values_per_batch: 4294967297L, },
        { ..limits, max_fields: 1, },
        { ..limits, max_depth: 1, },
      ] {
      let result = Ok(write(tighter, IPC_WRITE_MAX_BYTES)) catch {
        error => Err(error)
      }
      assert_true(result is Err(LimitExceeded(_)))
    }
  }
}

///|
fn large_list_dictionary_sibling_batch(
  nested : Bool,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let list : @arrow.DataType = LargeList(@arrow.Field::new("item", Null))
  let dictionary : @arrow.DataType = Dictionary(Int8, Utf8, false)
  let column = @arrow.ArrayData::new(
    list,
    1L,
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00",
      ).view(),
    ],
    children=[@arrow.ArrayData::new(Null, 1L)],
  )
  let column = if nested {
    @arrow.ArrayData::new(Struct([@arrow.Field::new("list", list)]), 1L, children=[
      column,
    ])
  } else {
    column
  }
  let schema = @arrow.Schema::new([
    @arrow.Field::new("data", column.data_type),
    @arrow.Field::new("category", dictionary),
  ])
  let builder = @arrow.ArrayBuilder::new(Utf8)
  builder.append(Some(@arrow.Text("seventeen letters")))
  let categories = @arrow.ArrayData::new(
    dictionary,
    1L,
    buffers=[@arrow.Buffer::new(b"\x00").view()],
    dictionary=builder.finish(),
  )
  @arrow.RecordBatch::new(schema, [column, categories])
}

///|
test "LargeList File and Stream enforce the body limit on sibling Utf8 dictionaries" {
  // The record uses 16 bytes of list offsets and 8 bytes of padded indices.
  // The dictionary uses 8 bytes of Utf8 offsets and 24 bytes of padded data.
  let limits = { ..ReadLimits::default(), max_body_bytes: 32, }
  for
    (file, nested) in [
      (false, false),
      (true, false),
      (false, true),
      (true, true),
    ] {
    let batch = large_list_dictionary_sibling_batch(nested)
    let schema = batch.schema
    let write = fn(
      limits : ReadLimits,
      output_limit : Int32,
    ) -> Bytes raise @arrow.ArrowError {
      if file {
        write_file_with_limits(schema, [batch], [], limits, output_limit~)
      } else {
        write_stream_with_limits(
          schema,
          [batch],
          limits,
          emit_deltas=false,
          output_limit~,
        )
      }
    }
    let bytes = write(limits, IPC_WRITE_MAX_BYTES)
    assert_eq(write(limits, bytes.length()), bytes)
    assert_true(
      (Ok(write(limits, bytes.length() - 1)) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
    let input = @arrow.Buffer::new(bytes).view()
    let mut offset = if file { 8 } else { 0 }
    for (kind, body_size) in [(1L, 0), (2L, 32), (3L, 24)] {
      let frame = frame_at(input, offset, limits).unwrap()
      assert_eq((frame.kind, frame.body.length), (kind, body_size))
      offset = frame.next
    }
    let data = if file {
      read_file(bytes, limits~)
    } else {
      read_stream(bytes, limits~)
    }
    assert_eq(data.batches.length(), 1)
    let values = data.batches[0].columns[1].dictionary.unwrap()
    assert_eq(
      @arrow.StringArray::new(values).get(0L),
      Some("seventeen letters"),
    )
    let result = Ok(
      write({ ..limits, max_body_bytes: 31, }, IPC_WRITE_MAX_BYTES),
    ) catch {
      error => Err(error)
    }
    assert_true(result is Err(LimitExceeded(_)))
  }
}

///|
test "LargeList writer rejects unsupported schemas in all writer modes" {
  let leaf = @arrow.Field::new("item", Utf8)
  let wide = @arrow.Field::new("large", LargeList(leaf))
  let schema = @arrow.Schema::new([wide])
  assert_true(read_file(write_file_lz4(schema, [])).schema == schema)
  assert_true(
    (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
      error => Err(error)
    })
    is Err(Unsupported(_)),
  )
  let unsupported : Array[@arrow.DataType] = [
    Struct([@arrow.Field::new("inner", Struct([wide]))]),
    List(wide),
    FixedSizeList(wide, 1),
    LargeList(wide),
    List(@arrow.Field::new("struct", Struct([wide]))),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Utf8, nullable=false), wide]),
        nullable=false,
      ),
      false,
    ),
    LargeList(@arrow.Field::new("item", Struct([leaf]))),
    LargeList(@arrow.Field::new("item", Utf8View)),
    LargeList(@arrow.Field::new("item", BinaryView)),
    LargeList(@arrow.Field::new("item", Dictionary(Int8, Utf8, false))),
    LargeList(
      @arrow.Field::new("item", Dictionary(Int8, Integer(Int64), false)),
    ),
  ]
  for kind in unsupported {
    let schema = @arrow.Schema::new([@arrow.Field::new("outer", kind)])
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
    assert_true(
      (Ok(write_file_lz4(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
  }
}
