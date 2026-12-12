///|
fn writer_fixed_size_list_fixture(
  file : Bool,
  element : @arrow.DataType,
  lz4~ : Bool = false,
) -> Bytes raise @arrow.ArrowError {
  let child = @arrow.Field::new("", element, metadata=[
    { key: b"tag", value: Some(b"first"), },
    { key: b"tag", value: Some(b""), },
  ])
  let empty_child = @arrow.Field::new(
    "要素",
    element,
    nullable=false,
  )
  let vector : @arrow.DataType = FixedSizeList(child, 2)
  let zero : @arrow.DataType = FixedSizeList(empty_child, 0)
  let schema = @arrow.Schema::new(
    [
      @arrow.Field::new("vector", vector, metadata=[
        { key: b"unit", value: Some(b""), },
      ]),
      @arrow.Field::new("zero", zero),
    ],
    metadata=[{ key: b"schema", value: Some(b"vector"), }],
  )
  let child_data = @arrow.ArrayData::new(
    child.data_type,
    11L,
    offset=1L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\xff\x0d").view(), 12L),
    buffers=[
      @arrow.Buffer::new(
        match element {
          Integer(Int8) => b"\x01\x01\x01\x01\x01\x80\x7f\xfe\x04\xad\x03\x01"
          Integer(UInt8) => b"\x01\x01\x01\x01\x01\x00\xff\x80\x04\xad\x80\x01"
          Integer(Int16) =>
            b"\x01\x00\x01\x00\x01\x00\x01\x00\x01\x00\x00\x80\xff\x7f\xfe\xfe\x34\x12\xad\xde\x56\x34\x01\x00"
          Integer(UInt16) =>
            b"\x01\x00\x01\x00\x01\x00\x01\x00\x01\x00\x00\x00\xff\xff\x34\x92\x34\x12\xad\xde\x00\x80\x01\x00"
          FloatingPoint(Half) =>
            b"\x00\x3c\x00\x3c\x00\x3c\x00\x3c\x00\x3c\x00\x80\x45\x7e\x00\xbe\x00\x41\xad\xde\x00\x42\x00\x3c"
          FloatingPoint(Double) =>
            b"\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x80\x45\x23\x01\x00\x00\x00\xf8\x7f\x00\x00\x00\x00\x00\x00\xf8\xbf\x00\x00\x00\x00\x00\x00\x04\x40\xef\xcd\xab\x89\x67\x45\x23\x01\x00\x00\x00\x00\x00\x00\x08\x40\x00\x00\x00\x00\x00\x00\xf0\x3f"
          FloatingPoint(Single) =>
            b"\x00\x00\x80\x3f\x00\x00\x80\x3f\x00\x00\x80\x3f\x00\x00\x80\x3f\x00\x00\x80\x3f\x00\x00\x00\x80\x45\x23\xc1\x7f\x00\x00\xc0\xbf\x00\x00\x20\x40\xef\xbe\xad\xde\x00\x00\x40\x40\x00\x00\x80\x3f"
          _ => abort("invalid FixedSizeList fixture element")
        },
      ).view(),
    ],
  )
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x37").view(), 6L)
  let batch = @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(vector, 4L, offset=1L, validity~, children=[
      child_data,
    ]),
    @arrow.ArrayData::new(zero, 4L, offset=1L, validity~, children=[
      child_data.slice(0L, 0L),
    ]),
  ])
  // The selected parent starts at 2 and the backing child selection starts at 5.
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 3L),
    batch.slice(4L, 0L),
  ]
  if lz4 {
    @ipc.write_file_lz4(schema, batches)
  } else if file {
    @ipc.write_file(schema, batches)
  } else {
    @ipc.write_stream(schema, batches)
  }
}
