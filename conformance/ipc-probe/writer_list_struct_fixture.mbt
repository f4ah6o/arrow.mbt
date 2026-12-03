///|
fn writer_list_struct_fixture(name : String) -> Bytes raise @arrow.ArrowError {
  let code = @arrow.Field::new("コード", Integer(Int8), metadata=[
    { key: b"\xff", value: Some(b"a\x00b"), },
    { key: b"tag", value: Some(b"value"), },
    { key: b"tag", value: Some(b""), },
  ])
  let text = @arrow.Field::new("text", Utf8, nullable=false)
  let flag = @arrow.Field::new("flag", Boolean)
  let absent = @arrow.Field::new("absent", Null)
  let details : @arrow.DataType = Struct([code, text, flag, absent])
  let kind : @arrow.DataType = List(
    @arrow.Field::new("要素", details, metadata=[
      { key: b"member", value: Some(b"\xfe"), },
    ]),
  )
  let empty_struct : @arrow.DataType = Struct([])
  let empty_kind : @arrow.DataType = List(
    @arrow.Field::new("empty element", empty_struct, nullable=false),
  )
  let schema = @arrow.Schema::new(
    [
      @arrow.Field::new("items", kind, metadata=[
        { key: b"parent", value: Some(b"list"), },
      ]),
      @arrow.Field::new("empties", empty_kind),
    ],
    metadata=[{ key: b"schema", value: Some(b""), }],
  )
  let codes = @arrow.ArrayData::new(
    code.data_type,
    10L,
    buffers=[@arrow.Buffer::new(b"0123abcd89").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x7f\x03").view(), 10L),
  ).slice(1L, 9L)
  let strings = writer_column(Utf8, [
    Some(Text("before 0")),
    Some(Text("before 1")),
    Some(Text("before 2")),
    Some(Text("before 3")),
    Some(Text("before 4")),
    Some(Text("日本語")),
    Some(Text("hidden struct")),
    Some(Text("hidden list")),
    Some(Text("")),
    Some(Text("after")),
  ]).slice(2L, 8L)
  let flags = @arrow.ArrayData::new(
    Boolean,
    11L,
    buffers=[@arrow.Buffer::new(b"\x40\x03").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\xff\x05").view(), 11L),
  ).slice(3L, 8L)
  let nulls = @arrow.ArrayData::new(Null, 8L)
  let records = @arrow.ArrayData::new(
    details,
    8L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\xef").view(), 8L),
    children=[codes, strings, flags, nulls],
  ).slice(1L, 7L)
  let empty_records = @arrow.ArrayData::new(empty_struct, 8L).slice(1L, 7L)
  let offsets = @arrow.Buffer::new(
    b"\x01\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00",
  ).view()
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x3b").view(), 6L)
  let batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 6L, validity~, buffers=[offsets], children=[
      records,
    ]),
    @arrow.ArrayData::new(empty_kind, 6L, validity~, buffers=[offsets], children=[
      empty_records,
    ]),
  ])
  let empty_offsets = @arrow.Buffer::new(b"").view()
  let no_offsets = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 0L, buffers=[empty_offsets], children=[records]),
    @arrow.ArrayData::new(empty_kind, 0L, buffers=[empty_offsets], children=[
      empty_records,
    ]),
  ])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 4L),
    batch.slice(3L, 0L),
    no_offsets,
  ]
  match name {
    "file-lz4-list-struct" => @ipc.write_file_lz4(schema, batches)
    "file-list-struct" => @ipc.write_file(schema, batches)
    _ => @ipc.write_stream(schema, batches)
  }
}
