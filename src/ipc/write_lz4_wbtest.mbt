///|
fn test_lz4_batch(
  columns : ReadOnlyArray[@arrow.ArrayData],
  wire_limit : Int32,
  raw_limit : Int32,
  workspace : Int32,
) -> WriteBatch raise @arrow.ArrowError {
  let budget = preflight_lz4_batch(
    columns,
    raw_limit,
    ReadLimits::default().max_metadata_bytes,
  )
  write_lz4_batch(columns, budget, wire_limit, workspace)
}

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
  let full = test_lz4_batch(columns, 4096, raw_size, 1024 * 1024)
  let encoded_size = full.body.bytes.length()
  let scratch = encoded_size - 8
  let workspace = 2 * 1032 +
    encoded_size +
    scratch +
    @lz4.encoder_memory_bound().to_int()
  let exact = test_lz4_batch(columns, encoded_size, raw_size, workspace)
  assert_eq(exact.body.bytes, full.body.bytes)
  assert_true(
    (Ok(test_lz4_batch(columns, encoded_size, raw_size - 1, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 raw body limit")),
  )
  assert_true(
    (Ok(test_lz4_batch(columns, encoded_size - 1, raw_size, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  assert_true(
    (Ok(test_lz4_batch(columns, encoded_size, raw_size, workspace - 1)) catch {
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
  let exact = test_lz4_batch([column], 40, 32, workspace)
  let body = @arrow.Buffer::new(Bytes::from_array(exact.body.bytes[:])).view()
  assert_eq(exact.buffers[1], (0L, 40L))
  assert_eq(signed(body, 0, 8), -1L)
  assert_eq(body.slice(8, 32).as_bytes_view(), input[:])
  assert_true(
    (Ok(test_lz4_batch([column], 39, 32, workspace)) catch {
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
  let raw_metadata = IPC_RECORD_METADATA_BASE + 16L * 8L
  let budget = preflight_lz4_batch(columns, 8, (raw_metadata + 8L).to_int())
  assert_eq(budget.raw_metadata(), raw_metadata)
  assert_eq(budget.padded_raw, 8L)
  let batch = write_lz4_batch(columns, budget, 32, 64)
  assert_eq(batch.nodes.length(), 3)
  assert_eq(batch.buffers.length(), 5)
  assert_true(
    (Ok(preflight_lz4_batch(columns, 8, (raw_metadata + 7L).to_int())) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 record metadata limit")),
  )
}

///|
test "LZ4 scalar List preflight charges the sliced child bytes hidden by a null parent" {
  check_lz4_list_budget(4)
}

///|
test "LZ4 LargeList preflight charges the sliced child bytes hidden by a null parent" {
  check_lz4_list_budget(8)
}

///|
fn sliced_lz4_scalar_list(
  width : Int32,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let item = @arrow.Field::new("item", Utf8)
  let kind : @arrow.DataType = if width == 8 {
    LargeList(item)
  } else {
    List(item)
  }
  let schema = @arrow.Schema::new([@arrow.Field::new("items", kind)])
  let builder = @arrow.ArrayBuilder::new(Utf8)
  for value in [Some("before"), Some("Z".repeat(4097)), None, Some("after")] {
    builder.append(value.map(text => @arrow.Scalar::Text(text)))
  }
  let offsets = WireBytes::new(4 * width)
  for index in [0L, 1L, 3L, 4L] {
    offsets.number(width, index)
  }
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x05").view(), 3L)
  let list = @arrow.ArrayData::new(
    kind,
    3L,
    validity~,
    buffers=[@arrow.Buffer::new(Bytes::from_array(offsets.bytes[:])).view()],
    children=[builder.finish()],
  ).slice(1L, 1L)
  @arrow.RecordBatch::new(schema, [list])
}

///|
fn check_lz4_list_budget(width : Int32) -> Unit raise {
  let batch = sliced_lz4_scalar_list(width)
  let schema = batch.schema
  // Parent validity and offsets followed by child validity, offsets and data.
  let raw = 1 + 2 * width + 1 + 12 + 4097
  let padded_raw = 8 + 2 * width + 8 + 16 + 4104
  let metadata = 104 + 16 * (2 + 5)
  let budget = preflight_lz4_batch(batch.columns, raw, metadata)
  assert_eq(budget.nodes, 2L)
  assert_eq(budget.descriptors, 5L)
  assert_eq(budget.raw, raw.to_int64())
  assert_eq(budget.padded_raw, padded_raw.to_int64())
  assert_eq(budget.wire_metadata(), metadata.to_int64())
  assert_true(
    (Ok(preflight_lz4_batch(batch.columns, raw, metadata - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 record metadata limit")),
  )
  let staged = write_lz4_batch(batch.columns, budget, raw - 1, 1024 * 1024)
  assert_eq(staged.nodes, [(1L, 1L), (2L, 1L)])
  let wire = staged.body.bytes.length()
  assert_true(wire < raw - 1)
  // The selected UTF-8 payload is the largest buffer. At the exact body
  // limit the candidate scratch is capped by the wire size minus its prefix.
  let workspace = 2 * padded_raw +
    wire +
    (wire - 8) +
    @lz4.encoder_memory_bound().to_int()
  assert_eq(
    write_lz4_batch(batch.columns, budget, wire, workspace).body.bytes,
    staged.body.bytes,
  )
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire - 1, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire, workspace - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 compression workspace limit")),
  )
  let limits = { ..ReadLimits::default(), max_body_bytes: raw, }
  let encoded = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  assert_eq(read_file(encoded, limits~).batches[0].num_rows, 1L)
  let tighter = { ..limits, max_body_bytes: raw - 1, }
  assert_true(
    (Ok(write_file_with_limits(schema, [batch], [], tighter, lz4=true)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 raw body limit")),
  )
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        [batch],
        [],
        { ..limits, max_values_per_batch: 2L, },
        lz4=true,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer batch row or value limit")),
  )
}

///|
test "LZ4 LargeList File charges the equivalent uncompressed File size" {
  let batch = sliced_lz4_scalar_list(8)
  let schema = batch.schema
  let empty = batch.slice(0L, 0L)
  let count = 16 + @lz4.encoder_memory_bound().to_int() / 4096
  let batches = ReadOnlyArray::makei(count, i => {
    if i == 1 {
      empty
    } else {
      batch
    }
  })
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(b"large"), },
  ]
  let exact = write_file(schema, batches, metadata~).length()
  let compressed = write_file_lz4(schema, batches, metadata~)
  assert_true(compressed.length() < exact - 1)
  let write = fn(output_limit : Int32) -> Bytes raise @arrow.ArrowError {
    write_file_with_limits(
      schema,
      batches,
      metadata,
      ReadLimits::default(),
      lz4=true,
      output_limit~,
    )
  }
  assert_eq(write(exact), compressed)
  assert_true(
    (Ok(write(exact - 1)) catch { error => Err(error) })
    is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
}

///|
fn sliced_lz4_list_struct() -> @arrow.RecordBatch raise @arrow.ArrowError {
  let kind : @arrow.DataType = Integer(UInt8)
  let element : @arrow.DataType = Struct([
    @arrow.Field::new("data", kind),
    @arrow.Field::new("missing", Null),
  ])
  let list : @arrow.DataType = List(@arrow.Field::new("item", element))
  let data = @arrow.ArrayData::new(kind, 4101L, buffers=[
    @arrow.Buffer::new(Bytes::makei(4101, _ => b'Z')).view(),
  ]).slice(1L, 4100L)
  let records = @arrow.ArrayData::new(element, 4100L, children=[
    data,
    @arrow.ArrayData::new(Null, 4100L),
  ]).slice(1L, 4099L)
  let offsets = @arrow.Buffer::new(
    b"\x00\x00\x00\x00\x01\x00\x00\x00\x02\x10\x00\x00\x03\x10\x00\x00",
  ).view()
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x05").view(), 3L)
  let column = @arrow.ArrayData::new(list, 3L, validity~, buffers=[offsets], children=[
    records,
  ]).slice(1L, 1L)
  @arrow.RecordBatch::new(
    @arrow.Schema::new([@arrow.Field::new("items", list)]),
    [column],
  )
}

///|
test "LZ4 List Struct preflight counts selected physical children under a null List" {
  let batch = sliced_lz4_list_struct()
  // List bitmap and offsets, then the aligned 4097-byte value buffer.
  let raw = 1 + 8 + 4097
  let padded = 8 + 8 + 4104
  // List, Struct, UInt8 and Null nodes. The Struct and UInt8 validity
  // descriptors are present even though both have length zero.
  let metadata = 104 + 16 * (4 + 5)
  let budget = preflight_lz4_batch(batch.columns, raw, metadata)
  assert_eq(budget.padded_raw, padded.to_int64())
  assert_eq(budget.wire_metadata(), metadata.to_int64())
  assert_true(
    (Ok(preflight_lz4_batch(batch.columns, raw - 1, metadata)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 raw body limit")),
  )
  assert_true(
    (Ok(preflight_lz4_batch(batch.columns, raw, metadata - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 record metadata limit")),
  )
  let wire = 4096
  let workspace = 2 * padded +
    wire +
    wire -
    8 +
    @lz4.encoder_memory_bound().to_int()
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire, workspace - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 compression workspace limit")),
  )
  let body = write_lz4_batch(batch.columns, budget, wire, workspace)
  assert_eq(body.nodes, [(1L, 1L), (4097L, 0L), (4097L, 0L), (4097L, 4097L)])
  assert_eq(body.buffers.length(), 5)
  let encoded_size = body.body.bytes.length()
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, encoded_size - 1, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
}

///|
test "LZ4 List Struct checks aggregate ordinary File size across all records" {
  let batch = sliced_lz4_list_struct()
  let schema = batch.schema
  let limits = ReadLimits::default()
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(b""), },
  ]
  let zero = batch.slice(1L, 0L)
  let few : ReadOnlyArray[@arrow.RecordBatch] = [batch, zero, batch]
  let small_limit = write_file(schema, few, metadata~).length() - 1
  // At this size, staging even the first batch would fail the workspace
  // check. The aggregate ordinary File check runs before any record staging.
  assert_true(small_limit.to_int64() < @lz4.encoder_memory_bound())
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        few,
        metadata,
        limits,
        lz4=true,
        output_limit=small_limit,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
  let count = 16 + @lz4.encoder_memory_bound().to_int() / 4096
  let batches = ReadOnlyArray::makei(count, i => {
    if i == 1 {
      zero
    } else {
      batch
    }
  })
  let exact = write_file(schema, batches, metadata~).length()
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
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        batches,
        metadata,
        limits,
        lz4=true,
        output_limit=exact - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
  for
    restricted in [
      { ..limits, max_rows: 0L, },
      { ..limits, max_values_per_batch: 12291L, },
    ] {
    assert_true(
      (Ok(write_file_with_limits(schema, [batch], [], restricted, lz4=true)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded("IPC writer batch row or value limit")),
    )
  }
  for restricted in [{ ..limits, max_fields: 3, }, { ..limits, max_depth: 2, }] {
    assert_true(
      (Ok(write_file_with_limits(schema, [], [], restricted, lz4=true)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded("IPC writer field or depth limit")),
    )
  }
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        few,
        [],
        { ..limits, max_messages: 3, },
        lz4=true,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer message limit")),
  )
}

///|
test "ARROW-022 raw compression body limit excludes raw padding" {
  let kind : @arrow.DataType = Integer(UInt8)
  let schema = @arrow.Schema::new([@arrow.Field::new("x", kind)])
  let column = @arrow.ArrayData::new(kind, 4097L, buffers=[
    @arrow.Buffer::new(Bytes::makei(4097, _ => b'Z')).view(),
  ])
  let batch = @arrow.RecordBatch::new(schema, [column])
  let limits = { ..ReadLimits::default(), max_body_bytes: 4097, }
  let encoded = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  assert_eq(read_file(encoded, limits~).batches[0].num_rows, 4097L)
  let tighter = { ..limits, max_body_bytes: 4096, }
  let r = Ok(write_file_with_limits(schema, [batch], [], tighter, lz4=true)) catch {
    e => Err(e)
  }
  assert_true(r is Err(LimitExceeded("IPC writer LZ4 raw body limit")))
}

///|
test "LZ4 top-level Struct charges hidden physical data against the decoded body limit" {
  let kind : @arrow.DataType = Struct([
    @arrow.Field::new("text", Utf8, nullable=false),
  ])
  let schema = @arrow.Schema::new([@arrow.Field::new("values", kind)])
  let builder = @arrow.ArrayBuilder::new(Utf8)
  let hidden = "Z".repeat(4097)
  for value in ["skip", "before", hidden, "日本語", "after"] {
    builder.append(Some(@arrow.Scalar::Text(value)))
  }
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x0d").view(), 4L)
  let column = @arrow.ArrayData::new(kind, 4L, validity~, children=[
    builder.finish().slice(1L, 4L),
  ]).slice(1L, 2L)
  let batch = @arrow.RecordBatch::new(schema, [column])
  // Parent bitmap, three Utf8 offsets, and both selected strings' bytes.
  let raw = 1 + 12 + 4097 + 9
  let limits = {
    ..ReadLimits::default(),
    max_body_bytes: raw,
    max_rows: 2L,
    max_values_per_batch: 4L,
    max_fields: 2,
    max_depth: 2,
  }
  let encoded = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  assert_true(encoded.length() < raw - 1)
  let reader = FileReader::new(@arrow.Buffer::new(encoded).view(), limits~)
  let decoded = reader.get_batch(0).columns[0]
  assert_true(decoded.is_physically_null(0L))
  let strings = @arrow.StringArray::new(decoded.children[0])
  assert_eq(strings.get(0L), Some(hidden))
  assert_eq(strings.get(1L), Some("日本語"))
  let tighter = { ..limits, max_body_bytes: raw - 1, }
  let restricted = FileReader::new(
    @arrow.Buffer::new(encoded).view(),
    limits=tighter,
  )
  assert_true(
    (Ok(restricted.get_batch(0)) catch { error => Err(error) })
    is Err(LimitExceeded("IPC decompressed body size")),
  )
  assert_true(
    (Ok(write_file_with_limits(schema, [batch], [], tighter, lz4=true)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 raw body limit")),
  )
  for restricted in [{ ..limits, max_fields: 1, }, { ..limits, max_depth: 1, }] {
    assert_true(
      (Ok(write_file_with_limits(schema, [], [], restricted, lz4=true)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded("IPC writer field or depth limit")),
    )
  }
  for
    restricted in [
      { ..limits, max_rows: 1L, },
      { ..limits, max_values_per_batch: 3L, },
    ] {
    assert_true(
      (Ok(write_file_with_limits(schema, [batch], [], restricted, lz4=true)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded("IPC writer batch row or value limit")),
    )
  }
}

///|
test "LZ4 FixedSizeList preflight counts sliced parent and child buffers" {
  check_fixed_size_list_lz4_budget(
    FloatingPoint(Half),
    b"\x00\x3c\x00\x3c\x00\x3c\x00\x80\x45\x7e\x00\xbe\x00\x41\xad\xde\x00\x42",
    b"\x00\x80\x45\x7e\x00\xbe\x00\x41\xad\xde\x00\x42",
    32,
    56,
  )
  check_fixed_size_list_lz4_budget(
    Integer(Int8),
    b"\x01\x02\x03\x80\x7f\xfe\x04\xad\x03",
    b"\x80\x7f\xfe\x04\xad\x03",
    24,
    48,
  )
  check_fixed_size_list_lz4_budget(
    Integer(Int16),
    b"\x01\x00\x02\x00\x03\x00\x00\x80\xff\x7f\xfe\xfe\x34\x12\xad\xde\x56\x34",
    b"\x00\x80\xff\x7f\xfe\xfe\x34\x12\xad\xde\x56\x34",
    32,
    56,
  )
  check_fixed_size_list_lz4_budget(
    Integer(UInt16),
    b"\x01\x00\x02\x00\x03\x00\x00\x00\xff\xff\x34\x92\x34\x12\xad\xde\x00\x80",
    b"\x00\x00\xff\xff\x34\x92\x34\x12\xad\xde\x00\x80",
    32,
    56,
  )
  for
    (element, width, padded_raw, wire) in [
      (@arrow.DataType::Integer(Int32), 4, 40, 64),
      (Integer(UInt32), 4, 40, 64),
      (Integer(Int64), 8, 64, 88),
      (Integer(UInt64), 8, 64, 88),
    ] {
    // Distinct byte sequences force raw fallback even for eight-byte elements.
    let values = Bytes::makei(9 * width, index => (index + 1).to_byte())
    let selected = Bytes::makei(6 * width, index => values[3 * width + index])
    check_fixed_size_list_lz4_budget(
      element, values, selected, padded_raw, wire,
    )
  }
}

///|
fn check_fixed_size_list_lz4_budget(
  element : @arrow.DataType,
  values : Bytes,
  selected : Bytes,
  padded_raw : Int32,
  wire : Int32,
) -> Unit raise {
  let leaf = @arrow.Field::new("item", element)
  let kind : @arrow.DataType = FixedSizeList(leaf, 2)
  let schema = @arrow.Schema::new([@arrow.Field::new("vector", kind)])
  let child = @arrow.ArrayData::new(
    leaf.data_type,
    8L,
    offset=1L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x7f\x01").view(), 9L),
    buffers=[@arrow.Buffer::new(values).view()],
  )
  let parent = @arrow.ArrayData::new(
    kind,
    4L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x0b").view(), 4L),
    children=[child],
  )
  let batch = @arrow.RecordBatch::new(schema, [parent]).slice(1L, 3L)
  // Two one-byte validity bitmaps and six child values.
  let metadata = 104 + 16 * (2 + 3)
  let raw = 2 + selected.length()
  let budget = preflight_lz4_batch(batch.columns, raw, metadata)
  assert_eq(budget.nodes, 2L)
  assert_eq(budget.descriptors, 3L)
  assert_eq(budget.raw, raw.to_int64())
  assert_eq(budget.padded_raw, padded_raw.to_int64())
  assert_eq(budget.wire_metadata(), metadata.to_int64())
  assert_true(
    (Ok(preflight_lz4_batch(batch.columns, raw - 1, metadata)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 raw body limit")),
  )
  assert_true(
    (Ok(preflight_lz4_batch(batch.columns, raw, metadata - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 record metadata limit")),
  )
  // All three buffers use the raw fallback with an eight-byte prefix.
  // Wider value buffers still need space for the attempted frame.
  let candidate = selected.length() - 1
  let frame_workspace = if candidate.to_int64() >= LZ4_MIN_FRAME_BYTES {
    candidate + @lz4.encoder_memory_bound().to_int()
  } else {
    0
  }
  let workspace = 2 * padded_raw + wire + frame_workspace
  let staged = write_lz4_batch(batch.columns, budget, wire, workspace)
  assert_eq(staged.nodes, [(3L, 1L), (6L, 1L)])
  assert_eq(staged.buffers, [
    (0L, 9L),
    (16L, 9L),
    (32L, 8L + selected.length().to_int64()),
  ])
  assert_eq(staged.body.bytes.length(), wire)
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire - 1, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire, workspace - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 compression workspace limit")),
  )
  let limits = {
    ..ReadLimits::default(),
    max_body_bytes: wire,
    max_values_per_batch: 9L,
  }
  let bytes = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  let decoded = read_file(bytes, limits~).batches[0]
  assert_eq(decoded.num_rows, 3L)
  let column = decoded.columns[0]
  let child = column.children[0]
  for index, is_null in [false, true, false] {
    assert_eq(column.is_physically_null(index.to_int64()), is_null)
  }
  for index, is_null in [false, false, false, false, true, false] {
    assert_eq(child.is_physically_null(index.to_int64()), is_null)
  }
  assert_eq(
    child.buffers[0].as_bytes_view(),
    selected[:],
  )
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        [batch],
        [],
        { ..limits, max_values_per_batch: 8L, },
        lz4=true,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer batch row or value limit")),
  )
}

///|
test "LZ4 FixedSizeList File charges the equivalent uncompressed File size" {
  let leaf = @arrow.Field::new("item", FloatingPoint(Half))
  let kind : @arrow.DataType = FixedSizeList(leaf, 2)
  let schema = @arrow.Schema::new([@arrow.Field::new("vector", kind)])
  let child = @arrow.ArrayData::new(leaf.data_type, 2048L, buffers=[
    @arrow.Buffer::new(Bytes::makei(4096, _ => b'Z')).view(),
  ])
  let parent = @arrow.ArrayData::new(kind, 1024L, children=[child])
  let batch = @arrow.RecordBatch::new(schema, [parent])
  // Leave room for compression workspace within the logical File limit.
  let count = 16 + @lz4.encoder_memory_bound().to_int() / 4096
  let batches = ReadOnlyArray::makei(count, _ => batch)
  let raw = write_file(schema, batches)
  let exact = raw.length()
  let compressed = write_file_lz4(schema, batches)
  assert_true(compressed.length() < exact - 1)
  let limits = ReadLimits::default()
  assert_eq(
    write_file_with_limits(
      schema,
      batches,
      [],
      limits,
      lz4=true,
      output_limit=exact,
    ),
    compressed,
  )
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        batches,
        [],
        limits,
        lz4=true,
        output_limit=exact - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
}

///|
fn sliced_lz4_struct_lists() -> @arrow.RecordBatch raise @arrow.ArrowError {
  let leaf = @arrow.Field::new("item", Integer(UInt8))
  let narrow : @arrow.DataType = List(leaf)
  let wide : @arrow.DataType = LargeList(leaf)
  let kind : @arrow.DataType = Struct([
    @arrow.Field::new("narrow", narrow),
    @arrow.Field::new("wide", wide),
    @arrow.Field::new("code", leaf.data_type),
  ])
  let bytes = @arrow.ArrayData::new(leaf.data_type, 4100L, buffers=[
    @arrow.Buffer::new(Bytes::makei(4100, _ => b'Z')).view(),
  ]).slice(1L, 4099L)
  let validity = @arrow.Bitmap::new(@arrow.Buffer::new(b"\x05").view(), 3L)
  let list = @arrow.ArrayData::new(
    narrow,
    3L,
    validity~,
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x00\x00\x01\x00\x00\x00\x02\x10\x00\x00\x03\x10\x00\x00",
      ).view(),
    ],
    children=[bytes],
  )
  let wide_list = @arrow.ArrayData::new(
    wide,
    3L,
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00",
      ).view(),
    ],
    children=[bytes],
  )
  let column = @arrow.ArrayData::new(kind, 3L, validity~, children=[
    list, wide_list, bytes,
  ]).slice(1L, 1L)
  @arrow.RecordBatch::new(
    @arrow.Schema::new([@arrow.Field::new("record", kind)]),
    [column],
  )
}

///|
test "LZ4 Struct with mixed List widths budgets all selected physical data" {
  let batch = sliced_lz4_struct_lists()
  let schema = batch.schema
  // Struct/List validity, 32-bit offsets and hidden bytes, then 64-bit
  // offsets, two more hidden bytes, and the scalar sibling.
  let raw = 1 + 1 + 8 + 4097 + 16 + 2 + 1
  let padded = 8 + 8 + 8 + 4104 + 16 + 8 + 8
  let metadata = 104 + 16 * (6 + 11)
  let budget = preflight_lz4_batch(batch.columns, raw, metadata)
  assert_eq(budget.raw, raw.to_int64())
  assert_eq(budget.padded_raw, padded.to_int64())
  assert_eq(budget.nodes, 6L)
  assert_eq(budget.descriptors, 11L)
  assert_eq(budget.wire_metadata(), metadata.to_int64())
  assert_true(
    (Ok(preflight_lz4_batch(batch.columns, raw, metadata - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 record metadata limit")),
  )
  let wire = 4096
  let workspace = 2 * padded +
    wire +
    (wire - 8) +
    @lz4.encoder_memory_bound().to_int()
  let staged = write_lz4_batch(batch.columns, budget, wire, workspace)
  assert_eq(staged.nodes, [
    (1L, 1L),
    (1L, 1L),
    (4097L, 0L),
    (1L, 0L),
    (2L, 0L),
    (1L, 0L),
  ])
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire, workspace - 1)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 compression workspace limit")),
  )
  let wire_exact = staged.body.bytes.length()
  ignore(write_lz4_batch(batch.columns, budget, wire_exact, workspace))
  assert_true(
    (Ok(write_lz4_batch(batch.columns, budget, wire_exact - 1, workspace)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )

  let limits = {
    ..ReadLimits::default(),
    max_fields: 6,
    max_depth: 3,
    max_messages: 2,
    max_rows: 1L,
    max_values_per_batch: 4103L,
    max_body_bytes: raw,
  }
  let file = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  assert_eq(read_file(file, limits~).batches[0].num_rows, 1L)
  let footer = ReadOnlyArray::makei(7, _ => @arrow.KeyValue::{
    key: b"footer",
    value: Some(b""),
  })
  assert_true(
    (Ok(write_file_with_limits(schema, [batch], footer, limits, lz4=true)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer metadata entry limit")),
  )
  for
    (restricted, reason) in [
      ({ ..limits, max_fields: 5, }, "IPC writer field or depth limit"),
      ({ ..limits, max_depth: 2, }, "IPC writer field or depth limit"),
      ({ ..limits, max_messages: 1, }, "IPC writer message limit"),
      ({ ..limits, max_rows: 0L, }, "IPC writer batch row or value limit"),
      (
        { ..limits, max_values_per_batch: 4102L, },
        "IPC writer batch row or value limit",
      ),
      ({ ..limits, max_body_bytes: raw - 1, }, "IPC writer LZ4 raw body limit"),
    ] {
    assert_true(
      (Ok(write_file_with_limits(schema, [batch], [], restricted, lz4=true)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(actual)) &&
      actual == reason,
    )
  }
  let other = @arrow.Schema::new(schema.fields, metadata=[
    { key: b"schema", value: Some(b"other"), },
  ])
  assert_true(
    (Ok(write_file_lz4(other, [batch])) catch { error => Err(error) })
    is Err(Invalid("IPC writer batch schema differs from its container")),
  )

  // A zero-row batch has only two nonempty offsets buffers. Each needs a
  // raw fallback prefix and padding, for 32 wire bytes versus 12 raw bytes.
  let zero = batch.slice(1L, 0L)
  let exact = { ..limits, max_body_bytes: 32, }
  ignore(write_file_with_limits(schema, [zero], [], exact, lz4=true))
  let short = { ..exact, max_body_bytes: 31, }
  assert_true(
    (Ok(write_file_with_limits(schema, [zero], [], short, lz4=true)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
}

///|
test "LZ4 Struct with mixed List widths charges the ordinary File size across batches" {
  let batch = sliced_lz4_struct_lists()
  let schema = batch.schema
  let zero = batch.slice(1L, 0L)
  let count = 16 + @lz4.encoder_memory_bound().to_int() / 4096
  let batches = ReadOnlyArray::makei(count, i => {
    if i == 1 {
      zero
    } else {
      batch
    }
  })
  let footer : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(b""), },
  ]
  let exact = write_file(schema, batches, metadata=footer).length()
  let limits = ReadLimits::default()
  let compressed = write_file_with_limits(
    schema,
    batches,
    footer,
    limits,
    lz4=true,
    output_limit=exact,
  )
  assert_true(compressed.length() < exact - 1)
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        batches,
        footer,
        limits,
        lz4=true,
        output_limit=exact - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
}
