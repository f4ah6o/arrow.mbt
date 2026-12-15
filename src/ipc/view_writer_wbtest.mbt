///|
fn view_test_buffer(bytes : Bytes) -> @arrow.BufferView {
  @arrow.Buffer::new(bytes).view()
}

///|
fn view_test_descriptors(
  entries : ArrayView[(Bytes, Int32, Int32)],
) -> @arrow.BufferView raise @arrow.ArrowError {
  let wire = WireBytes::new(16 * entries.length())
  for entry in entries {
    let (bytes, buffer, offset) = entry
    let start = wire.reserve(16)
    wire.put(start, 4, bytes.length().to_int64())
    let inline = bytes.length() <= 12
    for i in 0..<(if inline { bytes.length() } else { 4 }) {
      wire.bytes[start + 4 + i] = bytes[i]
    }
    if !inline {
      wire.put(start + 8, 4, buffer.to_int64())
      wire.put(start + 12, 4, offset.to_int64())
    }
  }
  view_test_buffer(Bytes::from_array(wire.bytes[:]))
}

///|
test "View writer emits only the selected spans with exact bitmap and descriptor padding" {
  let short = b"123456789012"
  let first = b"\x00\xffabcdefghijk"
  let second = b"abcdefghijklmno"
  let hidden = b"private-bytes!"
  let binary = @arrow.ArrayData::new(
    BinaryView,
    7L,
    offset=1L,
    validity=@arrow.Bitmap::new(
      view_test_buffer(b"\x7f\xff"),
      8L,
      bit_offset=3L,
    ),
    buffers=[
      view_test_descriptors([
        (b"", 0, 0),
        (hidden, 0, 20),
        (short, 0, 0),
        (first, 1, 3),
        (hidden, 0, 20),
        (b"", 0, 0),
        (second, 0, 4),
        (hidden, 0, 20),
      ]),
      view_test_buffer(b"headabcdefghijklmno!private-bytes!"),
      view_test_buffer(b"pre\x00\xffabcdefghijkpost"),
    ],
  ).slice(1L, 5L)
  let text = @arrow.ArrayBuilder::new(Utf8View)
  for value in ["", "日本語", "123456789012", "", "tail"] {
    text.append(Some(@arrow.Scalar::Text(value)))
  }
  let schema = @arrow.Schema::new([
    @arrow.Field::new("binary", BinaryView),
    @arrow.Field::new("text", Utf8View),
  ])
  let batch = @arrow.RecordBatch::new(schema, [binary, text.finish()])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [batch, batch.slice(3L, 0L)]
  for file in [false, true] {
    let bytes = if file {
      write_file(schema, batches)
    } else {
      write_stream(schema, batches)
    }
    let decoded = if file { read_file(bytes) } else { read_stream(bytes) }
    let data = view_test_buffer(bytes)
    let limits = ReadLimits::default()
    let schema_frame = frame_at(data, if file { 8 } else { 0 }, limits).unwrap()
    let fields = schema_frame.header.vector(1, 4, 2)
    assert_eq(fields.table(0).number(2, 1, 0L), 23L)
    assert_eq(fields.table(1).number(2, 1, 0L), 24L)
    let frame = frame_at(data, schema_frame.next, limits).unwrap()
    let counts = frame.header.vector(4, 8, 2)
    assert_eq(counts.count, 2)
    assert_eq(signed(counts.data, counts.position(0), 8), 1L)
    assert_eq(signed(counts.data, counts.position(1), 8), 0L)
    let buffers = frame.header.vector(2, 16, 5)
    assert_eq(buffers.count, 5)
    for i, pair in [(0L, 1L), (8L, 80L), (88L, 28L), (120L, 0L), (120L, 80L)] {
      let pos = buffers.position(i)
      assert_eq(
        (signed(buffers.data, pos, 8), signed(buffers.data, pos + 8, 8)),
        pair,
      )
    }
    assert_eq(frame.body.length, 200)
    assert_true(
      frame.body.slice(0, 8).as_bytes_view() ==
      b"\x1b\x00\x00\x00\x00\x00\x00\x00"[:],
    )
    let expected = view_test_descriptors([
      (short, 0, 0),
      (first, 0, 0),
      (b"", 0, 0),
      (b"", 0, 0),
      (second, 0, 13),
    ])
    assert_true(
      frame.body.slice(8, 80).as_bytes_view() == expected.as_bytes_view(),
    )
    assert_true(
      frame.body.slice(88, 32).as_bytes_view() ==
      b"\x00\xffabcdefghijkabcdefghijklmno\x00\x00\x00\x00"[:],
    )
    let binary = @arrow.BinaryArray::new(decoded.batches[0].columns[0])
    assert_true(binary.get(2L) is None)
    assert_eq(binary.get(3L).unwrap().length, 0)
    let zero = frame_at(data, frame.next, limits).unwrap()
    let counts = zero.header.vector(4, 8, 2)
    assert_eq(counts.count, 2)
    for i in 0..<2 {
      assert_eq(signed(counts.data, counts.position(i), 8), 0L)
    }
    assert_eq(zero.body.length, 0)
    assert_eq(decoded.batches[1].num_rows, 0L)
  }
}

///|
test "View writer preflights all columns and charges every selected alias before materializing" {
  let value = b"1234567890123"
  let view = @arrow.ArrayData::new(BinaryView, 2L, buffers=[
    view_test_descriptors([(value, 0, 0), (value, 0, 0)]),
    view_test_buffer(value),
  ])
  let scalar = @arrow.ArrayData::new(Integer(UInt8), 2L, buffers=[
    view_test_buffer(b"AB"),
  ])
  let columns : ReadOnlyArray[@arrow.ArrayData] = [view, scalar, view]
  // Per View: 32 descriptor bytes + 26 payload bytes + 6 alignment bytes.
  // The scalar adds 8 bytes. Metadata includes both selected payload buffers.
  assert_eq(
    preflight_batch_size(columns, 296, 136, IPC_RECORD_METADATA_BASE),
    440L,
  )
  let limits = {
    ..ReadLimits::default(),
    max_body_bytes: 136,
    max_metadata_bytes: 296,
  }
  let output = WireBytes::new(440)
  let block = output.write_batch_frame(columns, 2L, limits)
  assert_eq(block.body_size, 136L)
  assert_eq(block.metadata_size, 304L)
  assert_eq(output.bytes.length(), 440)
  for
    (body, metadata, available) in [
      (135, 296, 440),
      (136, 295, 440),
      (136, 296, 439),
    ] {
    let output = WireBytes::new(available)
    let limits = {
      ..limits,
      max_body_bytes: body,
      max_metadata_bytes: metadata,
    }
    assert_true(
      (Ok(output.write_batch_frame(columns, 2L, limits)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_eq(output.bytes.length(), 0)
  }
}

///|
test "View writer applies full UTF-8 validation to selected non-null slots" {
  let descriptors = view_test_descriptors([(b"\xff", 0, 0), (b"ok", 0, 0)])
  let column = @arrow.ArrayData::new(Utf8View, 2L, buffers=[descriptors])
  let schema = @arrow.Schema::new([@arrow.Field::new("text", Utf8View)])
  let batch = @arrow.RecordBatch::new(schema, [column])
  assert_true(
    (Ok(write_stream(schema, [batch])) catch { error => Err(error) })
    is Err(Invalid(_)),
  )
  assert_true(
    (Ok(write_file(schema, [batch])) catch { error => Err(error) })
    is Err(Invalid(_)),
  )
  let selected = batch.slice(1L, 1L)
  let stream = read_stream(write_stream(schema, [selected]))
  assert_eq(
    @arrow.StringArray::new(stream.batches[0].columns[0]).get(0L),
    Some("ok"),
  )
}

///|
test "View writer rejects nested Views and dictionary values of View type" {
  for view in [@arrow.BinaryView, @arrow.Utf8View] {
    let leaf = @arrow.Field::new("leaf", view)
    let kinds : Array[@arrow.DataType] = [
      List(leaf),
      Struct([leaf]),
      Dictionary(Int8, view, false),
    ]
    for kind in kinds {
      let schema = @arrow.Schema::new([@arrow.Field::new("column", kind)])
      assert_true(
        (Ok(write_file(schema, [])) catch { error => Err(error) })
        is Err(Unsupported(_)),
      )
      assert_true(
        (Ok(write_stream(schema, [])) catch { error => Err(error) })
        is Err(Unsupported(_)),
      )
    }
  }
}

///|
test "dictionary delta writer rejects root Views before emitting a schema frame" {
  let reason = "IPC Stream dictionary delta writer does not support top-level BinaryView or Utf8View"
  for view in [@arrow.BinaryView, @arrow.Utf8View] {
    let schema = @arrow.Schema::new([@arrow.Field::new("view", view)])
    let result = Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
      error => Err(error)
    }
    assert_true(result is Err(Unsupported(actual)) && actual == reason)
    let output = new_ipc_output()
    let result = Ok(
      output.write_batches(
        schema,
        [],
        ReadLimits::default(),
        allow_replacement=true,
        emit_deltas=true,
      ),
    ) catch {
      error => Err(error)
    }
    assert_true(result is Err(Unsupported(actual)) && actual == reason)
    assert_eq(output.bytes.length(), 0)
  }
  let kind = @arrow.Dictionary(Int8, Utf8, true)
  for view in [@arrow.BinaryView, @arrow.Utf8View] {
    let schema = @arrow.Schema::new([
      @arrow.Field::new("category", kind),
      @arrow.Field::new("view", view),
    ])
    let dictionary = @arrow.ArrayData::new(
      kind,
      1L,
      buffers=[view_test_buffer(b"\x00")],
      dictionary=delta_test_values([Some("category value")]),
    )
    let value = b"a long View value"
    let column = @arrow.ArrayData::new(view, 1L, buffers=[
      view_test_descriptors([(value, 0, 0)]),
      view_test_buffer(value),
    ])
    let batch = @arrow.RecordBatch::new(schema, [dictionary, column])
    let result = Ok(write_stream_with_dictionary_deltas(schema, [batch])) catch {
      error => Err(error)
    }
    assert_true(result is Err(Unsupported(actual)) && actual == reason)
    for file in [false, true] {
      let decoded = if file {
        read_file(write_file(schema, [batch]))
      } else {
        read_stream(write_stream(schema, [batch]))
      }
      assert_eq(decoded.schema, schema)
      let columns = decoded.batches[0].columns
      assert_true(columns[0].buffers[0].as_bytes_view() == b"\x00"[:])
      let values = @arrow.StringArray::new(columns[0].dictionary.unwrap())
      assert_eq(values.get(0L), Some("category value"))
      assert_true(
        @arrow.BinaryArray::new(columns[1]).get(0L).unwrap().as_bytes_view() ==
        value[:],
      )
    }
  }
}

///|
test "View writer budget checks descriptor, bitmap, metadata and payload limits" {
  // 1. Descriptor limit: 2 rows require 32 descriptor bytes; body_left=31 must
  // fail with the exact descriptor limit error before self.buffer(...).
  let short_view = @arrow.ArrayData::new(BinaryView, 2L, buffers=[
    view_test_descriptors([(b"a", 0, 0), (b"b", 0, 0)]),
  ])
  let desc_err : Result[Int64, @arrow.ArrowError] = Ok(
    preflight_batch_size([short_view], 1024, 31, IPC_RECORD_METADATA_BASE),
  ) catch {
    err => Err(err)
  }
  assert_true(
    desc_err is Err(LimitExceeded("IPC writer View descriptor limit")),
  )

  // 2. Inline-only View (size == 0) must not charge a payload buffer metadata entry.
  // Exact metadata cost for inline-only View (160 bytes) + 8-byte prefix + 32-byte body = 200.
  let inline_size = preflight_batch_size(
    [short_view],
    160,
    32,
    IPC_RECORD_METADATA_BASE,
  )
  assert_eq(inline_size, 200L)

  // 3. Nullable View (9 rows with 1 null): bitmap is (9 + 7) / 8 = 2 bytes,
  // padded to 8 bytes; descriptors are 9 * 16 = 144 bytes -> 152 body bytes total.
  let nine_entries : Array[(Bytes, Int32, Int32)] = []
  for _ in 0..<9 {
    nine_entries.push((b"x", 0, 0))
  }
  let nullable_view = @arrow.ArrayData::new(
    BinaryView,
    9L,
    validity=@arrow.Bitmap::new(view_test_buffer(b"\xfe\x01"), 9L),
    buffers=[view_test_descriptors(nine_entries[:])],
  )
  // Exact body budget 152 succeeds; 151 fails (kills nulls==0, +->-, /->*).
  ignore(
    preflight_batch_size([nullable_view], 1024, 152, IPC_RECORD_METADATA_BASE),
  )
  let null_body_err : Result[Int64, @arrow.ArrowError] = Ok(
    preflight_batch_size([nullable_view], 1024, 151, IPC_RECORD_METADATA_BASE),
  ) catch {
    err => Err(err)
  }
  assert_true(null_body_err is Err(LimitExceeded(_)))

  // 4. First long value (> 12 bytes) requires 16 extra metadata bytes.
  let long1 = b"1234567890123"
  let one_long = @arrow.ArrayData::new(BinaryView, 1L, buffers=[
    view_test_descriptors([(long1, 0, 0)]),
    view_test_buffer(long1),
  ])
  // Metadata budget 160 leaves 0 after node+validity+desc+variadic -> < 16.
  let meta_err : Result[Int64, @arrow.ArrowError] = Ok(
    preflight_batch_size([one_long], 160, 64, IPC_RECORD_METADATA_BASE),
  ) catch {
    err => Err(err)
  }
  assert_true(
    meta_err is Err(LimitExceeded("IPC writer View buffer metadata limit")),
  )

  // 5. Cumulative payload limit across two long values (13 + 13 = 26 bytes):
  // 2 descriptors = 32 bytes; body_left = 50 -> remaining 18 fits 13, but
  // second 13 exceeds 18 - 13 = 5 (while 13 <= 18 + 13).
  let two_long = @arrow.ArrayData::new(BinaryView, 2L, buffers=[
    view_test_descriptors([(long1, 0, 0), (long1, 0, 0)]),
    view_test_buffer(long1),
  ])
  let payload_err : Result[Int64, @arrow.ArrowError] = Ok(
    preflight_batch_size([two_long], 1024, 50, IPC_RECORD_METADATA_BASE),
  ) catch {
    err => Err(err)
  }
  assert_true(
    payload_err is Err(LimitExceeded("IPC writer View payload limit")),
  )
}
