///|
test "LZ4 file writer rejects unsupported nested, dictionary and view schemas without batches" {
  let leaf = @arrow.Field::new("item", Utf8)
  let record = @arrow.Field::new("record", Struct([leaf]))
  let nested = @arrow.Field::new("nested", List(record))
  let map : @arrow.DataType = Map(
    @arrow.Field::new(
      "entries",
      Struct([
        @arrow.Field::new("key", Utf8, nullable=false),
        @arrow.Field::new("value", Utf8),
      ]),
      nullable=false,
    ),
    false,
  )
  let kinds : Array[@arrow.DataType] = [
    LargeList(record),
    ListView(record),
    LargeListView(record),
    FixedSizeList(record, 1),
    List(nested),
    Struct([nested]),
    List(@arrow.Field::new("record", Struct([record]))),
    List(@arrow.Field::new("record", Struct([nested]))),
    List(
      @arrow.Field::new(
        "record",
        Struct([@arrow.Field::new("dictionary", Dictionary(Int8, Utf8, false))]),
      ),
    ),
    List(
      @arrow.Field::new("record", Struct([@arrow.Field::new("view", Utf8View)])),
    ),
    List(@arrow.Field::new("string view", Utf8View)),
    List(@arrow.Field::new("binary view", BinaryView)),
    List(@arrow.Field::new("list", List(leaf))),
    List(@arrow.Field::new("dictionary", Dictionary(Int8, Utf8, false))),
    LargeList(@arrow.Field::new("string view", Utf8View)),
    LargeList(@arrow.Field::new("binary view", BinaryView)),
    LargeList(@arrow.Field::new("list", List(leaf))),
    LargeList(@arrow.Field::new("dictionary", Dictionary(Int8, Utf8, false))),
    ListView(leaf),
    LargeListView(leaf),
    List(@arrow.Field::new("large list", LargeList(leaf))),
    Struct([record]),
    Struct([@arrow.Field::new("list", FixedSizeList(leaf, 1))]),
    Struct([@arrow.Field::new("map", map)]),
    Struct([@arrow.Field::new("string view", Utf8View)]),
    Struct([@arrow.Field::new("binary view", BinaryView)]),
    Struct([@arrow.Field::new("dictionary", Dictionary(Int8, Utf8, false))]),
    List(@arrow.Field::new("map", map)),
    Dictionary(Int8, Utf8, false),
    Utf8View,
    BinaryView,
  ]
  let elements : ReadOnlyArray[@arrow.DataType] = [
    List(leaf),
    LargeList(leaf),
    record.data_type,
    Utf8View,
    BinaryView,
    Dictionary(Int8, Utf8, false),
    map,
  ]
  for element in elements {
    let item = @arrow.Field::new("item", element)
    kinds.push(Struct([@arrow.Field::new("list", List(item))]))
    kinds.push(Struct([@arrow.Field::new("list", LargeList(item))]))
  }
  for kind in kinds {
    let schema = @arrow.Schema::new([@arrow.Field::new("values", kind)])
    assert_true(
      (Ok(@ipc.write_file_lz4(schema, [])) catch { error => Err(error) })
      is Err(Unsupported("IPC writer type")),
    )
  }
}

///|
test "LZ4 Map schema requires Utf8 keys and supported scalar values" {
  let key = @arrow.Field::new("key", Utf8, nullable=false)
  let value = @arrow.Field::new("value", Utf8)
  let entries = @arrow.Field::new(
    "entries",
    Struct([key, value]),
    nullable=false,
  )
  let map : @arrow.DataType = Map(entries, false)
  let kinds : ReadOnlyArray[(@arrow.DataType, @arrow.DataType)] = [
    (LargeUtf8, Utf8),
    (Integer(Int32), Utf8),
    (Utf8, map),
    (Utf8, List(value)),
    (Utf8, Utf8View),
    (Utf8, BinaryView),
    (Utf8, Dictionary(Int8, Utf8, false)),
  ]
  for (key_type, value_type) in kinds {
    let entries = @arrow.Field::new(
      "entries",
      Struct([
        @arrow.Field::new("key", key_type, nullable=false),
        @arrow.Field::new("value", value_type),
      ]),
      nullable=false,
    )
    let schema = @arrow.Schema::new([
      @arrow.Field::new("map", Map(entries, false)),
    ])
    assert_true(
      (Ok(@ipc.write_file_lz4(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
  }
}

///|
test "LZ4 scalar Struct distinguishes a schema-only File from a zero-row batch" {
  let kind : @arrow.DataType = Struct([@arrow.Field::new("text", Utf8)])
  let schema = @arrow.Schema::new([@arrow.Field::new("values", kind)])
  let no_batches = @ipc.write_file_lz4(schema, [])
  assert_eq(no_batches, @ipc.write_file(schema, []))
  let empty_batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 0L, children=[
      @arrow.ArrayBuilder::new(Utf8).finish(),
    ]),
  ])
  let bytes = @ipc.write_file_lz4(schema, [empty_batch])
  let reader = @ipc.FileReader::new(@arrow.Buffer::new(bytes).view())
  assert_true(reader.schema == schema)
  assert_eq(reader.num_batches(), 1)
  let batch = reader.get_batch(0)
  assert_eq(batch.num_rows, 0L)
  assert_eq(batch.columns[0].children[0].length, 0L)
  batch.validate_full()
}

///|
test "LZ4 scalar List distinguishes a schema-only File from a zero-row batch" {
  let kind : @arrow.DataType = List(@arrow.Field::new("item", Null))
  let schema = @arrow.Schema::new([@arrow.Field::new("lists", kind)])
  let no_batches = @ipc.write_file_lz4(schema, [])
  assert_eq(no_batches, @ipc.write_file(schema, []))
  let empty_batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 0L, buffers=[@arrow.Buffer::new(b"").view()], children=[
      @arrow.ArrayData::new(Null, 0L),
    ]),
  ])
  let bytes = @ipc.write_file_lz4(schema, [empty_batch])
  let reader = @ipc.FileReader::new(@arrow.Buffer::new(bytes).view())
  assert_true(reader.schema == schema)
  assert_eq(reader.num_batches(), 1)
  let batch = reader.get_batch(0)
  assert_eq(batch.num_rows, 0L)
  assert_eq(batch.columns[0].children[0].length, 0L)
  batch.validate_full()
}

///|
test "LZ4 file writer preserves empty and bufferless batches" {
  let schema = @arrow.Schema::new([@arrow.Field::new("nulls", Null)])
  let zero = @arrow.RecordBatch::new(schema, [@arrow.ArrayData::new(Null, 0L)])
  let three = @arrow.RecordBatch::new(schema, [@arrow.ArrayData::new(Null, 3L)])
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(b""), },
  ]
  let bytes = @ipc.write_file_lz4(schema, [zero, three], metadata~)
  let reader = @ipc.FileReader::new(@arrow.Buffer::new(bytes).view())
  assert_true(reader.schema == schema)
  assert_true(reader.metadata == metadata)
  assert_eq(reader.num_batches(), 2)
  assert_true(reader.get_batch(1).columns[0].is_logically_null(2L))
  assert_eq(reader.get_batch(0).num_rows, 0L)
  assert_eq(@ipc.read_file(@ipc.write_file_lz4(schema, [])).batches.length(), 0)
}

///|
test "LZ4 file writer normalizes sliced bitmaps and large offsets" {
  let schema = @arrow.Schema::new([@arrow.Field::new("text", LargeUtf8)])
  let text = "圧縮".repeat(30)
  let builder = @arrow.ArrayBuilder::new(LargeUtf8)
  for value in [Some("discard"), Some(text), None, Some(""), Some("after")] {
    builder.append(value.map(value => @arrow.Scalar::Text(value)))
  }
  let batch = @arrow.RecordBatch::new(schema, [builder.finish()]).slice(1L, 3L)
  let result = @ipc.read_file(@ipc.write_file_lz4(schema, [batch]))
  let column = @arrow.StringArray::new(result.batches[0].columns[0])
  assert_eq(column.get(0L), Some(text))
  assert_eq(column.get(1L), None)
  assert_eq(column.get(2L), Some(""))
}
