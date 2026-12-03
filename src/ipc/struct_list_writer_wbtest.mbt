///|
fn struct_list_budget_batch() -> @arrow.RecordBatch raise @arrow.ArrowError {
  let make_list = fn(
    leaf : @arrow.ArrayData,
    offsets : ReadOnlyArray[Int64],
  ) -> @arrow.ArrayData raise @arrow.ArrowError {
    @arrow.ArrayData::new(
      List(@arrow.Field::new("leaf", leaf.data_type)),
      3L,
      buffers=[map_test_offsets(offsets)],
      children=[leaf],
    ).slice(1L, 2L)
  }
  let numbers = make_list(
    @arrow.ArrayData::new(Integer(Int8), 9L, buffers=[
      @arrow.Buffer::new(b"012345678").view(),
    ]).slice(1L, 8L),
    [0L, 1L, 4L, 6L],
  )
  let nulls = make_list(@arrow.ArrayData::new(Null, 10L).slice(2L, 8L), [
    0L, 2L, 5L, 8L,
  ])
  let kind : @arrow.DataType = Struct([
    @arrow.Field::new("numbers", numbers.data_type),
    @arrow.Field::new("nulls", nulls.data_type),
    @arrow.Field::new("scalar", Null),
  ])
  let schema = @arrow.Schema::new([@arrow.Field::new("parent", kind)])
  let column = @arrow.ArrayData::new(
    kind,
    2L,
    children=[numbers, nulls, @arrow.ArrayData::new(Null, 2L)],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x01").view(), 2L),
  ).slice(1L, 1L)
  @arrow.RecordBatch::new(schema, [column])
}

///|
test "Struct with two Lists bounds physical rows, fields, depth, values and body on both routes" {
  let batch = struct_list_budget_batch()
  let schema = batch.schema
  let limits = {
    ..ReadLimits::default(),
    max_rows: 1L,
    max_fields: 6,
    max_depth: 3,
    max_values_per_batch: 9L,
    max_body_bytes: 32,
  }
  let stream = write_stream_with_limits(
    schema,
    [batch],
    limits,
    emit_deltas=false,
  )
  let file = write_file_with_limits(schema, [batch], [], limits)
  for
    decoded in [
      read_stream(stream, limits~).batches[0],
      read_file(file, limits~).batches[0],
    ] {
    let column = decoded.columns[0]
    assert_eq(column.validity.unwrap().get(0L), Some(false))
    let numbers = column.children[0]
    assert_true(numbers.validity is None)
    assert_eq(numbers.children[0].buffers[0].as_bytes_view().to_owned(), b"56")
    let nulls = column.children[1]
    assert_true(nulls.validity is None)
    assert_eq(nulls.children[0].length, 3L)
  }
  for
    tighter in [
      { ..limits, max_rows: 0L, },
      { ..limits, max_fields: 5, },
      { ..limits, max_depth: 2, },
      { ..limits, max_values_per_batch: 8L, },
      { ..limits, max_body_bytes: 31, },
    ] {
    assert_true(
      (Ok(write_stream_with_limits(schema, [batch], tighter, emit_deltas=false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(write_file_with_limits(schema, [batch], [], tighter)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(read_stream(stream, limits=tighter)) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(read_file(file, limits=tighter)) catch { error => Err(error) })
      is Err(LimitExceeded(_)),
    )
  }
}

///|
test "Struct List record preflight counts six nodes and seven descriptors" {
  let batch = struct_list_budget_batch()
  let limits = {
    ..ReadLimits::default(),
    max_metadata_bytes: 304,
    max_body_bytes: 32,
  }
  let block = WireBytes::new(344).write_batch_frame(batch.columns, 1L, limits)
  assert_eq(block.metadata_size, 312L)
  assert_eq(block.body_size, 32L)
  for
    (metadata, body, bytes) in [(303, 32, 344), (304, 31, 344), (304, 32, 343)] {
    let output = WireBytes::new(bytes)
    let tighter = {
      ..limits,
      max_metadata_bytes: metadata,
      max_body_bytes: body,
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
test "Struct List container metadata limits include the schema and File footer" {
  let batch = struct_list_budget_batch()
  let schema = batch.schema
  let stream = write_stream(schema, [batch])
  let file = write_file(schema, [batch])
  let stream_limit = signed(@arrow.Buffer::new(stream).view(), 4, 4).to_int()
  let file_buffer = @arrow.Buffer::new(file).view()
  let file_header = signed(file_buffer, 12, 4).to_int()
  let footer = signed(file_buffer, file.length() - 10, 4).to_int()
  // Record metadata is 304 bytes, as checked by the frame-level test.
  let stream_limit = stream_limit.max(304)
  let file_limit = file_header.max(footer).max(304)
  let limits = ReadLimits::default()
  assert_eq(
    write_stream_with_limits(
      schema,
      [batch],
      { ..limits, max_metadata_bytes: stream_limit, },
      emit_deltas=false,
    ),
    stream,
  )
  assert_eq(
    write_file_with_limits(schema, [batch], [], {
      ..limits,
      max_metadata_bytes: file_limit,
    }),
    file,
  )
  let stream_tighter = { ..limits, max_metadata_bytes: stream_limit - 1, }
  let file_tighter = { ..limits, max_metadata_bytes: file_limit - 1, }
  assert_true(
    (Ok(
      write_stream_with_limits(
        schema,
        [batch],
        stream_tighter,
        emit_deltas=false,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded(_)),
  )
  assert_true(
    (Ok(write_file_with_limits(schema, [batch], [], file_tighter)) catch {
      error => Err(error)
    })
    is Err(LimitExceeded(_)),
  )
}
