///|
fn writer_column(
  kind : @arrow.DataType,
  values : ReadOnlyArray[@arrow.Scalar?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let builder = @arrow.ArrayBuilder::new(kind)
  for value in values {
    builder.append(value)
  }
  builder.finish()
}

///|
fn writer_fixture(name : String) -> Bytes raise @arrow.ArrowError {
  if name == "file-list-utf8" || name == "file-lz4-list-utf8" {
    return writer_list_utf8_fixture(name == "file-lz4-list-utf8")
  }
  if name == "struct-list" || name == "file-struct-list" {
    return writer_struct_list_fixture(name == "file-struct-list")
  }
  match name {
    "fixed-size-list-half" =>
      return writer_fixed_size_list_fixture(false, FloatingPoint(Half))
    "file-fixed-size-list-half" =>
      return writer_fixed_size_list_fixture(true, FloatingPoint(Half))
    "fixed-size-list" =>
      return writer_fixed_size_list_fixture(false, FloatingPoint(Single))
    "file-fixed-size-list" =>
      return writer_fixed_size_list_fixture(true, FloatingPoint(Single))
    "fixed-size-list-double" =>
      return writer_fixed_size_list_fixture(false, FloatingPoint(Double))
    "file-fixed-size-list-double" =>
      return writer_fixed_size_list_fixture(true, FloatingPoint(Double))
    "file-lz4-fixed-size-list-half" =>
      return writer_fixed_size_list_fixture(true, FloatingPoint(Half), lz4=true)
    "file-lz4-fixed-size-list" =>
      return writer_fixed_size_list_fixture(
        true,
        FloatingPoint(Single),
        lz4=true,
      )
    "file-lz4-fixed-size-list-double" =>
      return writer_fixed_size_list_fixture(
        true,
        FloatingPoint(Double),
        lz4=true,
      )
    "fixed-size-list-int8" =>
      return writer_fixed_size_list_fixture(false, Integer(Int8))
    "file-fixed-size-list-int8" =>
      return writer_fixed_size_list_fixture(true, Integer(Int8))
    "file-lz4-fixed-size-list-int8" =>
      return writer_fixed_size_list_fixture(true, Integer(Int8), lz4=true)
    "fixed-size-list-uint8" =>
      return writer_fixed_size_list_fixture(false, Integer(UInt8))
    "file-fixed-size-list-uint8" =>
      return writer_fixed_size_list_fixture(true, Integer(UInt8))
    "file-lz4-fixed-size-list-uint8" =>
      return writer_fixed_size_list_fixture(true, Integer(UInt8), lz4=true)
    "fixed-size-list-int16" =>
      return writer_fixed_size_list_fixture(false, Integer(Int16))
    "file-fixed-size-list-int16" =>
      return writer_fixed_size_list_fixture(true, Integer(Int16))
    "file-lz4-fixed-size-list-int16" =>
      return writer_fixed_size_list_fixture(true, Integer(Int16), lz4=true)
    "fixed-size-list-uint16" =>
      return writer_fixed_size_list_fixture(false, Integer(UInt16))
    "file-fixed-size-list-uint16" =>
      return writer_fixed_size_list_fixture(true, Integer(UInt16))
    "file-lz4-fixed-size-list-uint16" =>
      return writer_fixed_size_list_fixture(true, Integer(UInt16), lz4=true)
    _ => ()
  }
  if name == "map" || name == "file-map" {
    return writer_map_fixture(name == "file-map")
  }
  if name == "list-struct" ||
    name == "file-list-struct" ||
    name == "file-lz4-list-struct" {
    return writer_list_struct_fixture(name)
  }
  if name == "struct" || name == "file-struct" || name == "file-lz4-struct" {
    return writer_struct_fixture(name)
  }
  if name == "fixed" || name == "file-fixed" {
    return writer_fixed_fixture(name == "file-fixed")
  }
  let (file, name) = match name {
    "file-basic" => (true, "basic")
    "file-empty" => (true, "empty")
    "file-absent-schema-value" => (true, "absent-schema-value")
    "file-absent-field-value" => (true, "absent-field-value")
    "file-absent-footer-value" => (true, "absent-footer-value")
    _ => (false, name)
  }
  if name == "absent-footer-value" {
    return @ipc.write_file(@arrow.Schema::new([]), [], metadata=[
      { key: b"k", value: None, },
    ])
  }
  if name == "empty" {
    let schema = @arrow.Schema::new([@arrow.Field::new("column", Utf8)])
    return if file {
      @ipc.write_file(schema, [])
    } else {
      @ipc.write_stream(schema, [])
    }
  }
  if name == "absent-schema-value" || name == "absent-field-value" {
    let entries : ReadOnlyArray[@arrow.KeyValue] = [{ key: b"k", value: None, }]
    let schema = if name == "absent-schema-value" {
      @arrow.Schema::new([], metadata=entries)
    } else {
      @arrow.Schema::new([@arrow.Field::new("column", Utf8, metadata=entries)])
    }
    return if file {
      @ipc.write_file(schema, [])
    } else {
      @ipc.write_stream(schema, [])
    }
  }
  if name != "basic" {
    raise @arrow.Invalid("unknown writer fixture")
  }
  let signed : @arrow.DataType = Integer(Int64)
  let unsigned : @arrow.DataType = Integer(UInt64)
  let fields : ReadOnlyArray[@arrow.Field] = [
    @arrow.Field::new("id", signed, nullable=false),
    @arrow.Field::new("id", unsigned),
    @arrow.Field::new("flag", Boolean),
    @arrow.Field::new("label", Utf8, metadata=[
      { key: b"unit", value: Some(b"text"), },
      { key: b"empty", value: Some(b""), },
    ]),
    @arrow.Field::new("large_label", LargeUtf8),
    @arrow.Field::new("raw", Binary),
    @arrow.Field::new("large_raw", LargeBinary),
    @arrow.Field::new("nulls", Null),
  ]
  let schema = @arrow.Schema::new(fields, metadata=[
    { key: b"k", value: Some(b"first"), },
    { key: b"k", value: Some(b""), },
    { key: b"", value: Some(b"empty key"), },
  ])
  let columns : ReadOnlyArray[@arrow.ArrayData] = [
    writer_column(signed, [
      Some(Signed(-7L)),
      Some(Signed(@int64.MIN_VALUE)),
      Some(Signed(-3L)),
      Some(Signed(-2L)),
      Some(Signed(0L)),
      Some(Signed(1L)),
      Some(Signed(2L)),
      Some(Signed(3L)),
      Some(Signed(@int64.MAX_VALUE)),
      Some(Signed(42L)),
    ]),
    writer_column(unsigned, [
      Some(Unsigned(0UL)),
      Some(Unsigned(@uint64.MAX_VALUE)),
      None,
      Some(Unsigned(3UL)),
      Some(Unsigned(4UL)),
      Some(Unsigned(5UL)),
      Some(Unsigned(6UL)),
      Some(Unsigned(7UL)),
      None,
      Some(Unsigned(9UL)),
    ]),
    writer_column(Boolean, [
      Some(Boolean(false)),
      Some(Boolean(true)),
      Some(Boolean(false)),
      None,
      Some(Boolean(true)),
      Some(Boolean(true)),
      Some(Boolean(false)),
      Some(Boolean(true)),
      Some(Boolean(false)),
      Some(Boolean(true)),
    ]),
    writer_column(Utf8, [
      Some(Text("dropped")),
      Some(Text("日本語")),
      Some(Text("")),
      None,
      Some(Text("df")),
      Some(Text("emoji 🧪")),
      Some(Text("x")),
      Some(Text("a\u{0}b")),
      None,
      Some(Text("later")),
    ]),
    writer_column(LargeUtf8, [
      Some(Text("before")),
      None,
      Some(Text("一")),
      Some(Text("")),
      Some(Text("rz")),
      Some(Text("e")),
      Some(Text("f")),
      None,
      Some(Text("終")),
      Some(Text("after")),
    ]),
    writer_column(Binary, [
      Some(ByteString(b"drop")),
      Some(ByteString(b"\x11")),
      None,
      Some(ByteString(b"\x00")),
      Some(ByteString(b"ab")),
      Some(ByteString(b"")),
      None,
      Some(ByteString(b"\xf0")),
      Some(ByteString(b"z")),
      Some(ByteString(b"end")),
    ]),
    writer_column(LargeBinary, [
      Some(ByteString(b"drop")),
      Some(ByteString(b"\xff\x00")),
      None,
      Some(ByteString(b"")),
      Some(ByteString(b"cd")),
      None,
      Some(ByteString(b"\x00")),
      None,
      Some(ByteString(b"a")),
      Some(ByteString(b"end")),
    ]),
    writer_column(Null, ReadOnlyArray::makei(10, _ => None)),
  ]
  let batch = @arrow.RecordBatch::new(schema, columns)
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 8L),
    batch.slice(5L, 0L),
    batch.slice(9L, 1L),
  ]
  if file {
    @ipc.write_file(schema, batches, metadata=[
      { key: b"comment", value: Some(b"example"), },
      { key: b"comment", value: Some(b""), },
    ])
  } else {
    @ipc.write_stream(schema, batches)
  }
}

///|
fn writer_list_utf8_fixture(lz4 : Bool) -> Bytes raise @arrow.ArrowError {
  let kind : @arrow.DataType = List(
    @arrow.Field::new("item", Utf8, metadata=[
      { key: b"leaf", value: Some(b"\xff\x00"), },
    ]),
  )
  let schema = @arrow.Schema::new([
    @arrow.Field::new("items", kind, metadata=[
      { key: b"parent", value: Some(b"list"), },
    ]),
  ], metadata=[{ key: b"schema", value: Some(b""), }])
  let child = writer_column(Utf8, [
    Some(Text("discard before child")),
    Some(Text("discard before list")),
    Some(Text("日本語")),
    None,
    Some(Text("hidden list ".repeat(20))),
    Some(Text("another hidden")),
    Some(Text("")),
    Some(Text("tail")),
    Some(Text("discard after")),
  ]).slice(1L, 8L)
  let offsets = @arrow.Buffer::new(
    b"\x00\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00\x07\x00\x00\x00\x08\x00\x00\x00",
  ).view()
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x3b").view(), 6L)
  let batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 6L, validity~, buffers=[offsets], children=[
      child,
    ]),
  ])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 4L),
    batch.slice(3L, 0L),
  ]
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(b"\xff\x00"), },
    { key: b"footer", value: Some(b""), },
  ]
  if lz4 {
    @ipc.write_file_lz4(schema, batches, metadata~)
  } else {
    @ipc.write_file(schema, batches, metadata~)
  }
}

///|
fn writer_response(name : String) -> Json {
  try {
    let bytes = writer_fixture(name)
    { "kind": "ok", "hex": Json::string(@hex.encode(bytes[:])) }
  } catch {
    error => error_json(error, "write")
  }
}
