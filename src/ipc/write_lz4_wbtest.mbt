///|
test "LZ4 writer checks exact aggregate raw, encoded and workspace limits" {
  // Each column has a zero-length validity buffer.
  let repeated = @arrow.ArrayData::new(Integer(UInt8), 1024L, buffers=[
    @arrow.Buffer::new(Bytes::makei(1024, _ => b'Z')).view(),
  ])
  let tiny = @arrow.ArrayData::new(Integer(UInt8), 3L, buffers=[
    @arrow.Buffer::new(b"xyz").view(),
  ])
  let columns : ReadOnlyArray[@arrow.ArrayData] = [repeated, tiny]
  let raw_size = 1027
  let full = write_lz4_batch(columns, 4096, raw_size, 1024 * 1024)
  let encoded_size = full.body.bytes.length()
  let scratch = encoded_size - 8
  let workspace = 2 * 1032 +
    encoded_size +
    scratch +
    @lz4.encoder_memory_bound().to_int()
  let exact = write_lz4_batch(columns, encoded_size, raw_size, workspace)
  assert_eq(exact.body.bytes, full.body.bytes)
  assert_true(
    (Ok(write_lz4_batch(columns, encoded_size, raw_size - 1, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 raw body limit")),
  )
  assert_true(
    (Ok(write_lz4_batch(columns, encoded_size - 1, raw_size, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  assert_true(
    (Ok(write_lz4_batch(columns, encoded_size, raw_size, workspace - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 compression workspace limit")),
  )
  let body = @arrow.Buffer::new(Bytes::from_array(exact.body.bytes[:])).view()
  assert_eq(exact.buffers[0], (0L, 0L))
  let (_, frame_length) = exact.buffers[1]
  assert_eq(signed(body, 0, 8), 1024L)
  let fallback = encoded_size - 16
  assert_eq(exact.buffers[2], (fallback.to_int64(), 0L))
  assert_eq(exact.buffers[3], (fallback.to_int64(), 11L))
  assert_eq((frame_length + 7L) / 8L * 8L, fallback.to_int64())
  assert_eq(signed(body, fallback, 8), -1L)
  assert_eq(
    body.slice(fallback + 8, 8).as_bytes_view(),
    b"xyz\x00\x00\x00\x00\x00"[:],
  )
  let frame_size = frame_length.to_int() - 8
  let frame = FixedArray::make(frame_size, b'\x00')
  let source = repeated.buffers[0].as_bytes_view()
  let encoder = @lz4.Encoder(linked=false, checksum=false)
  assert_eq(
    encode_lz4_frame(encoder, source, frame.mut_view(end=frame_size - 1)),
    None,
  )
  assert_eq(
    encode_lz4_frame(encoder, source, frame.mut_view()),
    Some(frame_size),
  )
}

///|
test "LZ4 writer stores a full raw buffer when the bounded frame does not fit" {
  let input = b"0123456789abcdefghijklmnopqrstuv"
  let column = @arrow.ArrayData::new(Integer(UInt8), 32L, buffers=[
    @arrow.Buffer::new(input).view(),
  ])
  let workspace = 1024 * 1024
  let exact = write_lz4_batch([column], 40, 32, workspace)
  let body = @arrow.Buffer::new(Bytes::from_array(exact.body.bytes[:])).view()
  assert_eq(exact.buffers[1], (0L, 40L))
  assert_eq(signed(body, 0, 8), -1L)
  assert_eq(body.slice(8, 32).as_bytes_view(), input[:])
  assert_true(
    (Ok(write_lz4_batch([column], 39, 32, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
}

///|
test "LZ4 File logical limit matches the exact ordinary File size" {
  let kind : @arrow.DataType = Integer(UInt8)
  let schema = @arrow.Schema::new([@arrow.Field::new("x", kind)])
  // One extra byte exercises raw body padding. Repeating the batch leaves
  // room for the encoder workspace and wire output even one byte below the
  // logical limit.
  let column = @arrow.ArrayData::new(kind, 4097L, buffers=[
    @arrow.Buffer::new(Bytes::makei(4097, _ => b'Z')).view(),
  ])
  let batch = @arrow.RecordBatch::new(schema, [column])
  let count = 16 + @lz4.encoder_memory_bound().to_int() / 4096
  let batches = ReadOnlyArray::makei(count, _ => batch)
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(b"separate"), },
  ]
  let limits = ReadLimits::default()
  let raw = write_file(schema, batches, metadata~)
  let exact = raw.length()
  let raw_view = @arrow.Buffer::new(raw).view()
  let first_record = 16 + signed(raw_view, 12, 4).to_int()
  let record_metadata = 96 + 16 + 2 * 16
  assert_eq(signed(raw_view, first_record + 4, 4), record_metadata.to_int64())
  let footer_size = signed(raw_view, exact - 10, 4).to_int()
  assert_eq(
    exact,
    first_record + count * (8 + record_metadata + 4104) + 8 + footer_size + 10,
  )
  let compressed = write_file_lz4(schema, batches, metadata~)
  assert_true(compressed.length() < exact - 1)
  assert_eq(
    write_file_with_limits(
      schema,
      batches,
      metadata,
      limits,
      lz4=true,
      output_limit=exact,
    ),
    compressed,
  )
  assert_eq(read_file(compressed).batches.length(), count)
  // Removing the footer and trailer from the limit also exercises rejection
  // while adding records, before the final charge for the shared File bytes.
  for output_limit in [exact - 1, exact - footer_size - 19] {
    assert_true(
      (Ok(
        write_file_with_limits(
          schema,
          batches,
          metadata,
          limits,
          lz4=true,
          output_limit~,
        ),
      ) catch {
        error => Err(error)
      })
      is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
    )
  }
}

///|
test "LZ4 file writer limit matches both reader body limits" {
  // Incompressible here because the buffer is shorter than the frame header.
  let kind : @arrow.DataType = FixedSizeBinary(9)
  let schema = @arrow.Schema::new([@arrow.Field::new("x", kind)])
  let column = @arrow.ArrayData::new(kind, 1L, buffers=[
    @arrow.Buffer::new(b"123456789").view(),
  ])
  let batch = @arrow.RecordBatch::new(schema, [column])
  let limits = { ..ReadLimits::default(), max_body_bytes: 24, }
  let encoded = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  assert_eq(read_file(encoded, limits~).batches[0].num_rows, 1L)
  let output_limit = encoded.length()
  assert_true(write_file(schema, [batch]).length() < output_limit - 1)
  assert_eq(
    write_file_with_limits(schema, [batch], [], limits, lz4=true, output_limit~),
    encoded,
  )
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        [batch],
        [],
        limits,
        lz4=true,
        output_limit=output_limit - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  let tighter = { ..limits, max_body_bytes: 23, }
  assert_true(
    (Ok(write_file_with_limits(schema, [batch], [], tighter, lz4=true)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded(_)),
  )
  assert_true(
    (Ok(read_file(encoded, limits=tighter)) catch { error => Err(error) })
    is Err(LimitExceeded(_)),
  )
}

///|
test "LZ4 logical preflight counts zero-size descriptors before allocating" {
  let empty = @arrow.Buffer::new(b"").view()
  let columns : ReadOnlyArray[@arrow.ArrayData] = [
    @arrow.ArrayData::new(Null, 0L),
    @arrow.ArrayData::new(Utf8, 0L, buffers=[empty, empty]),
    @arrow.ArrayData::new(Boolean, 0L, buffers=[empty]),
  ]
  // Five descriptors, three nodes, plus the aligned string offset.
  let logical = 8L + IPC_RECORD_METADATA_BASE + 16L * 8L + 8L
  let exact : Lz4FileBudget = { remaining: logical, }
  let batch = write_lz4_batch(columns, 32, 8, 64, logical_budget=exact)
  assert_eq(exact.remaining, 0L)
  assert_eq(batch.nodes.length(), 3)
  assert_eq(batch.buffers.length(), 5)
  let tighter : Lz4FileBudget = { remaining: logical - 1L, }
  // Zero workspace makes the order observable: logical budget fails first.
  let result = Ok(write_lz4_batch(columns, 32, 8, 0, logical_budget=tighter)) catch {
    error => Err(error)
  }
  assert_true(
    result is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
  assert_eq(tighter.remaining, logical - 1L)
}
