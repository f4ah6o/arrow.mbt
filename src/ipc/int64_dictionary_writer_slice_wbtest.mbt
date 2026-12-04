///|
test "Int64 writer emits a sliced first dictionary for a standalone zero-row record" {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("category", Dictionary(Int8, Integer(Int64), false)),
  ])
  let selected = b"\x00\x00\x00\x00\x00\x00\x00\x80\xaa\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x20\x00"
  // The hidden prefix and the nonzero raw slot under the selected null differ.
  let values = @arrow.ArrayData::new(
    Integer(Int64),
    3L,
    offset=1L,
    buffers=[@arrow.Buffer::new(b"12345678" + selected).view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x0b").view(), 4L),
  )
  let batch = int64_writer_batch(schema, values).slice(1L, 0L)
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [batch]
  let limits = {
    ..ReadLimits::default(),
    max_rows: 3L,
    max_values_per_batch: 3L,
  }
  for file in [true, false] {
    fn write(limits : ReadLimits) -> Bytes raise @arrow.ArrowError {
      if file {
        write_file_with_limits(schema, batches, [], limits)
      } else {
        write_stream_with_limits(schema, batches, limits, emit_deltas=false)
      }
    }
    let output = write(limits)
    for
      tighter in [
        { ..limits, max_rows: 2L, },
        { ..limits, max_values_per_batch: 2L, },
      ] {
      assert_true(
        (Ok(write(tighter)) catch { error => Err(error) })
        is Err(@arrow.LimitExceeded("IPC writer dictionary row or value limit")),
      )
    }
    let readback = if file {
      read_file(output).batches
    } else {
      read_stream(output).batches
    }
    assert_eq(readback.length(), 1)
    assert_eq(readback[0].num_rows, 0L)
    let column = readback[0].columns[0]
    assert_eq(column.length, 0L)
    let dictionary = column.dictionary.unwrap()
    assert_eq(dictionary.length, 3L)
    assert_eq(dictionary.offset, 0L)
    assert_eq(dictionary.buffers[0].as_bytes_view(), selected[:])
    let validity = dictionary.validity.unwrap()
    assert_eq(validity.bit_offset, 0L)
    assert_eq(validity.buffer().as_bytes_view(), b"\x05"[:])
    assert_false(dictionary.is_physically_null(0L))
    assert_true(dictionary.is_physically_null(1L))
    assert_false(dictionary.is_physically_null(2L))
  }
}
