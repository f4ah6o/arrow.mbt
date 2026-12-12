///|
fn writer_map_fixture(name : String) -> Bytes raise @arrow.ArrowError {
  let key = @arrow.Field::new("鍵", Utf8, nullable=false, metadata=[
    { key: b"tag", value: Some(b"first"), },
    { key: b"tag", value: Some(b""), },
  ])
  let value = @arrow.Field::new("値", Integer(Int8), metadata=[
    { key: b"\xff", value: Some(b"a\x00b"), },
  ])
  let entries = @arrow.Field::new("組", Struct([key, value]), nullable=false, metadata=[
    { key: b"entries", value: Some(b"\xfe"), },
  ])
  let kind : @arrow.DataType = Map(entries, true)
  let schema = @arrow.Schema::new(
    [
      @arrow.Field::new("items", kind, metadata=[
        { key: b"parent", value: Some(b"map"), },
      ]),
    ],
    metadata=[{ key: b"schema", value: Some(b""), }],
  )
  let keys = writer_column(Utf8, [
    Some(Text("before 0")),
    Some(Text("before 1")),
    Some(Text("before 2")),
    Some(Text("before 3")),
    Some(Text("before 4")),
    Some(Text("")),
    Some(Text("日本語")),
    Some(Text("hidden".repeat(32))),
    Some(Text("z")),
    Some(Text("after")),
  ]).slice(2L, 8L)
  let values = @arrow.ArrayData::new(
    value.data_type,
    11L,
    buffers=[@arrow.Buffer::new(b"012345abcd9").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x7f\x07").view(), 11L),
  ).slice(3L, 8L)
  let records = @arrow.ArrayData::new(entries.data_type, 8L, children=[
    keys, values,
  ]).slice(1L, 7L)
  let offsets = @arrow.Buffer::new(
    b"\x01\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00",
  ).view()
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x3b").view(), 6L)
  let batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 6L, validity~, buffers=[offsets], children=[
      records,
    ]),
  ])
  let no_offsets = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(kind, 0L, buffers=[@arrow.Buffer::new(b"").view()], children=[
      records,
    ]),
  ])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 4L),
    batch.slice(3L, 0L),
    no_offsets,
  ]
  match name {
    "file-lz4-map" => @ipc.write_file_lz4(schema, batches)
    "file-map" => @ipc.write_file(schema, batches)
    _ => @ipc.write_stream(schema, batches)
  }
}
