///|
test "FixedSizeList writer budgets selected rows, values and all three aligned buffers" {
  let leaf = @arrow.Field::new("", FloatingPoint(Single))
  let kind : @arrow.DataType = FixedSizeList(leaf, 1)
  let schema = @arrow.Schema::new([@arrow.Field::new("vector", kind)])
  let child = @arrow.ArrayData::new(
    leaf.data_type,
    4L,
    offset=1L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x17").view(), 5L),
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x80\x3f\x00\x00\x80\x3f\x00\x00\x00\x80\x45\x23\xc1\x7f\x00\x00\x80\x3f",
      ).view(),
    ],
  )
  let parent = @arrow.ArrayData::new(
    kind,
    4L,
    children=[child],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x0b").view(), 4L),
  )
  let batch = @arrow.RecordBatch::new(schema, [parent]).slice(1L, 2L)
  let limits = {
    ..ReadLimits::default(),
    max_rows: 2L,
    max_values_per_batch: 4L,
    max_fields: 2,
    max_depth: 2,
    max_body_bytes: 24,
  }
  // Two FieldNodes and three Buffer entries: parent validity, child validity,
  // and eight child value bytes, including the NaN underneath the null parent.
  assert_eq(
    preflight_batch_size(batch.columns, 176, 24, IPC_RECORD_METADATA_BASE),
    208L,
  )
  assert_true(
    (Ok(preflight_batch_size(batch.columns, 175, 24, IPC_RECORD_METADATA_BASE)) catch {
      error => Err(error)
    })
    is Err(@arrow.LimitExceeded(_)),
  )
  for file in [true, false] {
    fn write(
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
      is Err(@arrow.LimitExceeded(_)),
    )
    for
      tighter in [
        { ..limits, max_body_bytes: 23, },
        { ..limits, max_values_per_batch: 3L, },
        { ..limits, max_rows: 1L, },
        { ..limits, max_fields: 1, },
        { ..limits, max_depth: 1, },
      ] {
      assert_true(
        (Ok(write(tighter, IPC_WRITE_MAX_BYTES)) catch { error => Err(error) })
        is Err(@arrow.LimitExceeded(_)),
      )
    }
    let selected = if file {
      read_file(bytes).batches[0]
    } else {
      read_stream(bytes).batches[0]
    }
    assert_eq(selected.schema, schema)
    let column = selected.columns[0]
    assert_eq(column.buffers.length(), 0)
    assert_true(column.is_physically_null(1L))
    assert_true(column.children[0].is_physically_null(1L))
    assert_eq(
      column.children[0].buffers[0].as_bytes_view(),
      b"\x00\x00\x00\x80\x45\x23\xc1\x7f"[:],
    )
  }
}

///|
test "FixedSizeList width zero does not multiply or divide by its parent offset" {
  let leaf = @arrow.Field::new("", FloatingPoint(Single))
  let kind : @arrow.DataType = FixedSizeList(leaf, 0)
  let schema = @arrow.Schema::new([@arrow.Field::new("zero", kind)])
  let child = @arrow.ArrayData::new(leaf.data_type, 0L, buffers=[
    @arrow.Buffer::new(b"").view(),
  ])
  let parent = @arrow.ArrayData::new(kind, 1L, offset=9223372036854775806L, children=[
    child,
  ])
  let batch = @arrow.RecordBatch::new(schema, [parent])
  let batches = read_stream(write_stream(schema, [batch])).batches
  assert_eq(batches[0].columns[0].children[0].length, 0L)
  assert_eq(batches[0].num_rows, 1L)
}

///|
test "FixedSizeList rejects unsupported placement, leaves and writer modes with no batches" {
  let float = @arrow.Field::new("", FloatingPoint(Single))
  let fixed = @arrow.Field::new("vector", FixedSizeList(float, 2))
  let schema = @arrow.Schema::new([fixed])
  assert_true(
    (Ok(write_file_lz4(schema, [])) catch { error => Err(error) })
    is Err(@arrow.Unsupported(_)),
  )
  assert_true(
    (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
      error => Err(error)
    })
    is Err(@arrow.Unsupported(_)),
  )
  let unsupported : Array[@arrow.DataType] = [
    List(fixed),
    Struct([fixed]),
    List(@arrow.Field::new("struct", Struct([fixed]))),
    Struct([@arrow.Field::new("list", List(fixed))]),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Utf8, nullable=false), fixed]),
        nullable=false,
      ),
      false,
    ),
    FixedSizeList(fixed, 1),
    FixedSizeList(@arrow.Field::new("", FloatingPoint(Double)), 1),
    FixedSizeList(@arrow.Field::new("", Integer(Int32)), 1),
    FixedSizeList(@arrow.Field::new("", Dictionary(Int8, Utf8, false)), 1),
  ]
  for kind in unsupported {
    let schema = @arrow.Schema::new([@arrow.Field::new("unsupported", kind)])
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
  }
}
