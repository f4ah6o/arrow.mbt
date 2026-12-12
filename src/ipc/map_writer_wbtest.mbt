///|
fn map_test_offsets(
  values : ReadOnlyArray[Int64],
) -> @arrow.BufferView raise @arrow.ArrowError {
  let offsets = WireBytes::new(values.length() * 4)
  for value in values {
    offsets.number(4, value)
  }
  @arrow.Buffer::new(Bytes::from_array(offsets.bytes[:])).view()
}

///|
fn map_test_entries(
  entries_mask? : Byte,
  keys_mask? : Byte,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let keys_validity = keys_mask.map(mask => {
    @arrow.Bitmap::new(
      @arrow.Buffer::new(Bytes::from_array([mask][:])).view(),
      7L,
    )
  })
  let entries_validity = entries_mask.map(mask => {
    @arrow.Bitmap::new(
      @arrow.Buffer::new(Bytes::from_array([mask][:])).view(),
      6L,
    )
  })
  let keys = @arrow.ArrayData::new(
    Utf8,
    7L,
    buffers=[
      map_test_offsets([0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L]),
      @arrow.Buffer::new(b"").view(),
    ],
    validity?=keys_validity,
  ).slice(1L, 6L)
  let values = @arrow.ArrayData::new(Null, 8L).slice(2L, 6L)
  let kind : @arrow.DataType = Struct([
    @arrow.Field::new("key", Utf8, nullable=false),
    @arrow.Field::new("value", Null),
  ])
  @arrow.ArrayData::new(kind, 6L, validity?=entries_validity, children=[
    keys, values,
  ]).slice(1L, 5L)
}

///|
fn map_test_batch(
  entries : @arrow.ArrayData,
  offsets~ : ReadOnlyArray[Int64] = [1L, 4L],
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let kind : @arrow.DataType = Map(
    @arrow.Field::new("entries", entries.data_type, nullable=false),
    false,
  )
  let schema = @arrow.Schema::new([@arrow.Field::new("map", kind)])
  let column = @arrow.ArrayData::new(
    kind,
    1L,
    buffers=[map_test_offsets(offsets)],
    children=[entries],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x00").view(), 1L),
  )
  @arrow.RecordBatch::new(schema, [column])
}

///|
test "Map checks the emitted entries and keys in their own logical views" {
  // Offsets [1, 4] select entries bits 2..4 and key bits 3..5.
  let entries = map_test_entries(entries_mask=b'\x1c', keys_mask=b'\x38')
  check_map_entries(entries.slice(1L, 3L))
  check_map_entries(entries.slice(5L, 0L))
  let batch = map_test_batch(entries.slice(1L, 3L), offsets=[0L, 3L])
  let compressed = write_file_lz4(batch.schema, [batch])
  let column = read_file(compressed).batches[0].columns[0]
  assert_true(column.is_logically_null(0L))
  assert_eq(column.children[0].length, 3L)
  for
    invalid in [
      map_test_entries(entries_mask=b'\x37'),
      map_test_entries(keys_mask=b'\x6f'),
    ] {
    assert_true(
      (Ok(check_map_entries(invalid.slice(1L, 3L))) catch {
        error => Err(error)
      })
      is Err(Invalid(_)),
    )
    // The memory model also rejects null entries or keys under a null
    // parent when constructing the batch before it can reach the Writer.
    assert_true(
      (Ok(map_test_batch(invalid)) catch { error => Err(error) })
      is Err(Invalid(_)),
    )
  }
  let entries = map_test_entries()
  let invalid_offsets : ReadOnlyArray[ReadOnlyArray[Int64]] = [
    [-1L, 4L],
    [4L, 1L],
    [1L, 6L],
    [1L],
  ]
  for invalid in invalid_offsets {
    assert_true(
      (Ok(map_test_batch(entries, offsets=invalid)) catch {
        error => Err(error)
      })
      is Err(Invalid(_)),
    )
  }
  // Exactly the entries view length is a valid exclusive stop.
  let batch = map_test_batch(entries, offsets=[4L, 5L])
  ignore(write_file(batch.schema, [batch]))
}

///|
test "Map Writer and Reader share schema and selected-value limits" {
  let batch = map_test_batch(map_test_entries())
  let field = batch.schema.fields[0]
  let schema = @arrow.Schema::new([field, field])
  let batch = @arrow.RecordBatch::new(schema, [
    batch.columns[0],
    batch.columns[0],
  ])
  let limits = {
    ..ReadLimits::default(),
    max_depth: 3,
    max_fields: 8,
    max_rows: 1L,
    max_values_per_batch: 20L,
    max_body_bytes: 64,
  }
  let bytes = write_stream_with_limits(
    schema,
    [batch],
    limits,
    emit_deltas=false,
  )
  let stream = read_stream(bytes, limits~)
  assert_eq(stream.batches[0].columns[1].children[0].length, 3L)
  for
    tighter in [
      { ..limits, max_depth: 2, },
      { ..limits, max_fields: 7, },
      { ..limits, max_rows: 0L, },
      { ..limits, max_values_per_batch: 19L, },
      { ..limits, max_body_bytes: 63, },
    ] {
    assert_true(
      (Ok(write_stream_with_limits(schema, [batch], tighter, emit_deltas=false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(read_stream(bytes, limits=tighter)) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
  }
}

///|
test "Map preflight bounds the aligned body and record frame before emission" {
  let batch = map_test_batch(map_test_entries())
  // Four nodes, six buffer descriptors and a 32-byte aligned body.
  let limits = {
    ..ReadLimits::default(),
    max_metadata_bytes: 256,
    max_body_bytes: 32,
  }
  let block = WireBytes::new(296).write_batch_frame(batch.columns, 1L, limits)
  assert_eq(block.metadata_size, 264L)
  assert_eq(block.body_size, 32L)
  for
    (metadata_limit, body_limit, available) in [
      (255, 32, 296),
      (256, 31, 296),
      (256, 32, 295),
    ] {
    let output = WireBytes::new(available)
    let tighter = {
      ..limits,
      max_metadata_bytes: metadata_limit,
      max_body_bytes: body_limit,
    }
    assert_true(
      (Ok(output.write_batch_frame(batch.columns, 1L, tighter)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_eq(output.bytes.length(), 0)
  }
}

///|
test "LZ4 Map budgets selected entries and both leaves under a null Map row" {
  let batch = map_test_batch(map_test_entries())
  // Four nodes and six descriptors, including empty entries/key validity
  // and key data. Null values contribute a node and no buffers.
  let raw = 25 // 1 byte of validity and 8 + 16 bytes of offsets.
  let metadata = 264
  let budget = preflight_lz4_batch(batch.columns, raw, metadata)
  assert_eq(budget.nodes, 4L)
  assert_eq(budget.descriptors, 6L)
  assert_eq(budget.raw, raw.to_int64())
  assert_eq(budget.padded_raw, 32L)
  assert_eq(budget.raw_metadata(), 256L)
  assert_eq(budget.wire_metadata(), metadata.to_int64())
  for (raw_limit, metadata_limit) in [(raw - 1, metadata), (raw, metadata - 1)] {
    assert_true(
      (Ok(preflight_lz4_batch(batch.columns, raw_limit, metadata_limit)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
  let wire = 56 // Three nonempty buffers, all too small for an LZ4 frame.
  let workspace = 2 * 32 + wire
  let staged = write_lz4_batch(batch.columns, budget, wire, workspace)
  assert_eq(staged.body.bytes.length(), wire)
  assert_eq(staged.nodes, [(1L, 1L), (3L, 0L), (3L, 0L), (3L, 3L)])
  for
    (wire_limit, workspace_limit) in [
      (wire - 1, workspace),
      (wire, workspace - 1),
    ] {
    assert_true(
      (Ok(write_lz4_batch(batch.columns, budget, wire_limit, workspace_limit)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
  let limits = {
    ..ReadLimits::default(),
    max_rows: 1L,
    max_values_per_batch: 10L,
    max_messages: 2,
    max_body_bytes: wire,
  }
  let schema = batch.schema
  let compressed = write_file_with_limits(schema, [batch], [], limits, lz4=true)
  let exact = compressed.length()
  assert_eq(
    write_file_with_limits(
      schema,
      [batch],
      [],
      limits,
      lz4=true,
      output_limit=exact,
    ),
    compressed,
  )
  for
    tighter in [
      { ..limits, max_values_per_batch: 9L, },
      { ..limits, max_messages: 1, },
      { ..limits, max_body_bytes: wire - 1, },
    ] {
    assert_true(
      (Ok(write_file_with_limits(schema, [batch], [], tighter, lz4=true)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
  let logical = write_file(schema, [batch]).length()
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        [batch],
        [],
        limits,
        lz4=true,
        output_limit=logical - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer LZ4 logical File byte limit")),
  )
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        [batch],
        [],
        limits,
        lz4=true,
        output_limit=exact - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
}

///|
test "Map Writer rejects dictionary leaves and view keys" {
  let utf8_key = @arrow.Field::new("key", Utf8, nullable=false)
  let scalar = @arrow.Field::new("value", Boolean)
  for
    (key, value) in [
      (@arrow.Field::new("key", Utf8View, nullable=false), scalar),
      (
        @arrow.Field::new("key", Dictionary(Int8, Utf8, false), nullable=false),
        scalar,
      ),
      (utf8_key, @arrow.Field::new("value", Dictionary(Int8, Utf8, false))),
    ] {
    let entries = @arrow.Field::new(
      "entries",
      Struct([key, value]),
      nullable=false,
    )
    let schema = @arrow.Schema::new([
      @arrow.Field::new("map", Map(entries, false)),
    ])
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(Unsupported(_)),
    )
  }
}

///|
test "Map 64-bit value offsets share the batch body and selected-value budgets" {
  let keys = @arrow.ArrayData::new(Utf8, 1L, buffers=[
    map_test_offsets([0L, 0L]),
    @arrow.Buffer::new(b"").view(),
  ])
  let make_column = fn(
    value_type : @arrow.DataType,
  ) -> @arrow.ArrayData raise @arrow.ArrowError {
    let entry_type : @arrow.DataType = Struct([
      @arrow.Field::new("key", Utf8, nullable=false),
      @arrow.Field::new("value", value_type),
    ])
    let offset_bytes = b"\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00"
    let value = @arrow.ArrayData::new(value_type, 1L, buffers=[
      @arrow.Buffer::new(offset_bytes).view(),
      @arrow.Buffer::new(b"x").view(),
    ])
    let entries = @arrow.ArrayData::new(entry_type, 1L, children=[keys, value])
    let kind : @arrow.DataType = Map(
      @arrow.Field::new("entries", entry_type, nullable=false),
      false,
    )
    @arrow.ArrayData::new(kind, 1L, buffers=[map_test_offsets([0L, 1L])], children=[
      entries,
    ])
  }
  let text = make_column(LargeUtf8)
  let binary = make_column(LargeBinary)
  let schema = @arrow.Schema::new([
    @arrow.Field::new("text", text.data_type),
    @arrow.Field::new("binary", binary.data_type),
  ])
  let batch = @arrow.RecordBatch::new(schema, [text, binary])
  let limits = {
    ..ReadLimits::default(),
    max_fields: 8,
    max_depth: 3,
    max_values_per_batch: 8L,
    max_body_bytes: 80,
  }
  let bytes = write_stream_with_limits(
    schema,
    [batch],
    limits,
    emit_deltas=false,
  )
  assert_eq(read_stream(bytes, limits~).batches[0].columns.length(), 2)
  for
    tighter in [
      { ..limits, max_values_per_batch: 7L, },
      { ..limits, max_body_bytes: 79, },
    ] {
    assert_true(
      (Ok(write_stream_with_limits(schema, [batch], tighter, emit_deltas=false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(read_stream(bytes, limits=tighter)) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
  }
}
