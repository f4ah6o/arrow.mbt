///|
fn writer_struct_list_offsets(
  values : ReadOnlyArray[Byte],
  width : Int32,
) -> @arrow.BufferView {
  let bytes = []
  for value in values {
    bytes.push(value)
    for _ in 1..<width {
      bytes.push(0)
    }
  }
  @arrow.Buffer::new(Bytes::from_array(bytes[:])).view()
}

///|
fn writer_struct_list_fixture(
  file : Bool,
  large~ : Bool = false,
  mixed~ : Bool = false,
  lz4~ : Bool = false,
  schema_only~ : Bool = false,
) -> Bytes raise @arrow.ArrowError {
  let number = @arrow.Field::new("要素", Integer(Int8), metadata=[
    { key: b"tag", value: Some(b"first"), },
    { key: b"tag", value: Some(b""), },
  ])
  let text = @arrow.Field::new("text", LargeUtf8, nullable=false, metadata=[
    { key: b"\xff", value: Some(b"a\x00b"), },
  ])
  let numbers_type : @arrow.DataType = if large {
    LargeList(number)
  } else {
    List(number)
  }
  let numbers = @arrow.Field::new("numbers", numbers_type, metadata=[
    { key: b"member", value: Some(b"list"), },
  ])
  let labels_large = large && !mixed
  let labels_type : @arrow.DataType = if labels_large {
    LargeList(text)
  } else {
    List(text)
  }
  let labels = @arrow.Field::new("labels", labels_type)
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
  if schema_only {
    return if lz4 {
      @ipc.write_file_lz4(schema, [])
    } else if file {
      @ipc.write_file(schema, [])
    } else {
      @ipc.write_stream(schema, [])
    }
  }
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
    Some(Text(if lz4 { "hidden".repeat(128) } else { "hidden" })),
    Some(Text("tail")),
    Some(Text("after")),
  ]).slice(1L, 7L)
  let numbers_width = if large { 8 } else { 4 }
  let labels_width = if labels_large { 8 } else { 4 }
  let numbers_list = @arrow.ArrayData::new(
    numbers.data_type,
    7L,
    buffers=[
      writer_struct_list_offsets([0, 1, 2, 4, 5, 6, 6, 7], numbers_width),
    ],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x6f").view(), 7L),
    children=[numbers_data],
  ).slice(1L, 6L)
  let labels_list = @arrow.ArrayData::new(
    labels.data_type,
    8L,
    buffers=[
      writer_struct_list_offsets([0, 1, 2, 3, 4, 5, 5, 6, 7], labels_width),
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
  if lz4 {
    let all = [..batches, batch.slice(3L, 2L)]
    @ipc.write_file_lz4(schema, ReadOnlyArray::from_array(all[:]))
  } else if file {
    @ipc.write_file(schema, batches)
  } else {
    @ipc.write_stream(schema, batches)
  }
}
