///|
fn writer_struct_fixture(format : String) -> Bytes raise @arrow.ArrowError {
  let member = @arrow.Field::new("コード", Integer(Int8), metadata=[
    { key: b"\xff", value: Some(b"a\x00b"), },
    { key: b"tag", value: Some(b"value"), },
    { key: b"tag", value: Some(b""), },
  ])
  let text = @arrow.Field::new("text", Utf8, nullable=false)
  let details : @arrow.DataType = Struct([member, text])
  let schema = @arrow.Schema::new([
    @arrow.Field::new("details", details, metadata=[
      { key: b"parent", value: Some(b"metadata"), },
    ]),
    @arrow.Field::new("empty", Struct([])),
  ])
  let bytes = @arrow.ArrayData::new(
    member.data_type,
    7L,
    buffers=[@arrow.Buffer::new(b"XLabczR").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x6f").view(), 7L),
  ).slice(1L, 5L)
  let strings = writer_column(Utf8, [
    Some(Text("before view")),
    Some(Text("before view")),
    Some(Text("before parent")),
    Some(Text("日本語")),
    Some(Text("hidden")),
    Some(Text("")),
    Some(Text("after parent")),
  ]).slice(2L, 5L)
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x1b").view(), 5L)
  let batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(details, 5L, validity~, children=[bytes, strings]),
    @arrow.ArrayData::new(Struct([]), 5L, validity~),
  ])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 3L),
    batch.slice(5L, 0L),
  ]
  match format {
    "file-lz4-struct" => @ipc.write_file_lz4(schema, batches)
    "file-struct" => @ipc.write_file(schema, batches)
    _ => @ipc.write_stream(schema, batches)
  }
}
