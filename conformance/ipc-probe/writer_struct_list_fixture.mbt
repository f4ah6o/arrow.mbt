///|
fn writer_struct_list_fixture(file : Bool) -> Bytes raise @arrow.ArrowError {
  let number = @arrow.Field::new("要素", Integer(Int8), metadata=[
    { key: b"tag", value: Some(b"first"), },
    { key: b"tag", value: Some(b""), },
  ])
  let text = @arrow.Field::new("text", LargeUtf8, nullable=false, metadata=[
    { key: b"\xff", value: Some(b"a\x00b"), },
  ])
  let numbers = @arrow.Field::new("numbers", List(number), metadata=[
    { key: b"member", value: Some(b"list"), },
  ])
  let labels = @arrow.Field::new("labels", List(text))
  let code = @arrow.Field::new("code", Integer(Int8), nullable=false)
  let kind : @arrow.DataType = Struct([numbers, code, labels])
  let schema = @arrow.Schema::new(
    [
      @arrow.Field::new("summary", kind, metadata=[
        { key: b"parent", value: Some(b"struct"), },
      ]),
    ],
    metadata=[{ key: b"schema", value: Some(b""), }],
  )
  // The selected Struct, List members and scalar leaves all start at
  // different physical offsets. The two Lists select different leaf ranges.
  let numbers_data = @arrow.ArrayData::new(
    number.data_type,
    9L,
    buffers=[@arrow.Buffer::new(b"0123abcd8").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\xef\x01").view(), 9L),
  ).slice(2L, 7L)
  let labels_data = writer_column(LargeUtf8, [
    Some(Text("before 0")),
    Some(Text("before 1")),
    Some(Text("before 2")),
    Some(Text("before 3")),
    Some(Text("日本語")),
    Some(Text("hidden")),
    Some(Text("tail")),
    Some(Text("after")),
  ]).slice(1L, 7L)
  let numbers_list = @arrow.ArrayData::new(
    numbers.data_type,
    7L,
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x05\x00\x00\x00\x06\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00",
      ).view(),
    ],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x6f").view(), 7L),
    children=[numbers_data],
  ).slice(1L, 6L)
  let labels_list = @arrow.ArrayData::new(
    labels.data_type,
    8L,
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00\x04\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00",
      ).view(),
    ],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\xbf").view(), 8L),
    children=[labels_data],
  ).slice(2L, 6L)
  let codes = @arrow.ArrayData::new(code.data_type, 7L, buffers=[
    @arrow.Buffer::new(b"01\x0a\x14\x1e\x28z").view(),
  ]).slice(1L, 6L)
  let summary = @arrow.ArrayData::new(
    kind,
    6L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x3b").view(), 6L),
    children=[numbers_list, codes, labels_list],
  )
  let batch = @arrow.RecordBatch::new(schema, [summary])
  let empty_offsets = @arrow.Buffer::new(b"").view()
  let empty = @arrow.ArrayData::new(kind, 0L, children=[
    @arrow.ArrayData::new(numbers.data_type, 0L, buffers=[empty_offsets], children=[
      numbers_data,
    ]),
    codes,
    @arrow.ArrayData::new(labels.data_type, 0L, buffers=[empty_offsets], children=[
      labels_data,
    ]),
  ])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 4L),
    batch.slice(3L, 0L),
    @arrow.RecordBatch::new(schema, [empty]),
  ]
  if file {
    @ipc.write_file(schema, batches)
  } else {
    @ipc.write_stream(schema, batches)
  }
}
