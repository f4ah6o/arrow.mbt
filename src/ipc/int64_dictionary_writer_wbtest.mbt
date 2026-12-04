///|
fn int64_writer_batch(
  schema : @arrow.Schema,
  values : @arrow.ArrayData,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let indices = @arrow.ArrayData::new(
    schema.fields[0].data_type,
    4L,
    buffers=[@arrow.Buffer::new(b"\x02\xff\x01\x00").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x0d").view(), 4L),
    dictionary=values,
  )
  @arrow.RecordBatch::new(schema, [indices])
}

///|
test "Int64 writer compares sliced logical values and writes raw fixed-width slots" {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("category", Dictionary(Int8, Integer(Int64), true)),
  ])
  let first_bytes = b"\x00\x00\x00\x00\x00\x00\x00\x80\x55\x00\x00\x00\x00\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\x7f"
  let first = @arrow.ArrayData::new(
    Integer(Int64),
    3L,
    buffers=[@arrow.Buffer::new(first_bytes).view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x05").view(), 3L),
  )
  let second = @arrow.ArrayData::new(
    Integer(Int64),
    3L,
    offset=1L,
    buffers=[
      @arrow.Buffer::new(
        b"12345678\x00\x00\x00\x00\x00\x00\x00\x80\xaa\x00\x00\x00\x00\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\x7f",
      ).view(),
    ],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x0b").view(), 4L),
  )
  let batch = int64_writer_batch(schema, first)
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 0L),
    int64_writer_batch(schema, second),
  ]
  let limits = {
    ..ReadLimits::default(),
    max_messages: 4,
    max_body_bytes: 32, // Three eight-byte values plus padded validity.
    max_values_per_batch: 4L,
  }
  for file in [true, false] {
    fn write(
      limits : ReadLimits,
      output_limit : Int32,
    ) -> Bytes raise @arrow.ArrowError {
      if file {
        write_file_with_limits(schema, batches, [], limits, output_limit~)
      } else {
        write_stream_with_limits(
          schema,
          batches,
          limits,
          emit_deltas=false,
          output_limit~,
        )
      }
    }
    let output = write(limits, IPC_WRITE_MAX_BYTES)
    assert_eq(write(limits, output.length()), output)
    assert_true(
      (Ok(write(limits, output.length() - 1)) catch { error => Err(error) })
      is Err(@arrow.LimitExceeded(_)),
    )
    for
      tighter in [
        { ..limits, max_messages: 3, },
        { ..limits, max_body_bytes: 31, },
        { ..limits, max_values_per_batch: 3L, },
        { ..limits, max_values_per_batch: 2L, },
      ] {
      assert_true(
        (Ok(write(tighter, IPC_WRITE_MAX_BYTES)) catch { error => Err(error) })
        is Err(@arrow.LimitExceeded(_)),
      )
    }
    let batches = if file {
      read_file(output).batches
    } else {
      read_stream(output).batches
    }
    assert_eq(batches[0].num_rows, 0L)
    let column = batches[1].columns[0]
    assert_eq(column.buffers[0].as_bytes_view(), b"\x02\xff\x01\x00"[:])
    assert_eq(
      column.dictionary.unwrap().buffers[0].as_bytes_view(),
      first_bytes[:],
    )
    assert_true(column.is_physically_null(1L))
    assert_false(column.is_physically_null(2L))
    assert_true(column.is_logically_null(2L))
  }
}

///|
test "opt-in Writer preserves the existing View rejection for mixed schemas" {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("category", Dictionary(Int8, Integer(Int64), false)),
    @arrow.Field::new("view", Utf8View),
  ])
  assert_true(
    (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
      error => Err(error)
    })
    is Err(
      @arrow.Unsupported(
        "IPC Stream dictionary delta writer does not support top-level BinaryView or Utf8View",
      ),
    ),
  )
}

///|
test "opt-in Writer preserves the existing FixedSizeList rejection in both field orders" {
  let category = @arrow.Field::new(
    "category",
    Dictionary(Int8, Integer(Int64), false),
  )
  let float = @arrow.Field::new("item", FloatingPoint(Single))
  let fixed = @arrow.Field::new("vector", FixedSizeList(float, 2))
  for
    schema in [
      @arrow.Schema::new([category, fixed]),
      @arrow.Schema::new([fixed, category]),
    ] {
    assert_true(
      (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
        error => Err(error)
      })
      is Err(@arrow.Unsupported("IPC writer type")),
    )
  }
}
