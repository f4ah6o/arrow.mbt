///|
fn struct_list_budget_batch(
  large~ : Bool = false,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let make_list = fn(
    leaf : @arrow.ArrayData,
    offsets : ReadOnlyArray[Int64],
    wide : Bool,
  ) -> @arrow.ArrayData raise @arrow.ArrowError {
    let item = @arrow.Field::new("leaf", leaf.data_type)
    let kind : @arrow.DataType = if wide { LargeList(item) } else { List(item) }
    let width = if wide { 8 } else { 4 }
    let wire = WireBytes::new(offsets.length() * width)
    for offset in offsets {
      wire.number(width, offset)
    }
    @arrow.ArrayData::new(
      kind,
      3L,
      buffers=[@arrow.Buffer::new(Bytes::from_array(wire.bytes[:])).view()],
      children=[leaf],
    ).slice(1L, 2L)
  }
  let numbers = make_list(
    @arrow.ArrayData::new(Integer(Int8), 9L, buffers=[
      @arrow.Buffer::new(b"012345678").view(),
    ]).slice(1L, 8L),
    [0L, 1L, 4L, 6L],
    large,
  )
  let nulls = make_list(
    @arrow.ArrayData::new(Null, 10L).slice(2L, 8L),
    [0L, 2L, 5L, 8L],
    false,
  )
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
test "Struct LargeList bounds mixed list members and container bytes" {
  let batch = struct_list_budget_batch(large=true)
  let schema = batch.schema
  let limits = {
    ..ReadLimits::default(),
    max_rows: 1L,
    max_fields: 6,
    max_depth: 3,
    max_values_per_batch: 9L,
    max_body_bytes: 40,
    max_messages: 2,
  }
  for file in [false, true] {
    let write = fn(
      limits : ReadLimits,
      output_limit : Int32,
      batches : ReadOnlyArray[@arrow.RecordBatch],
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
    for schema_only in [false, true] {
      let batches : ReadOnlyArray[@arrow.RecordBatch] = if schema_only {
        []
      } else {
        [batch]
      }
      let bytes = write(limits, IPC_WRITE_MAX_BYTES, batches)
      let buffer = @arrow.Buffer::new(bytes).view()
      let header_size = signed(buffer, if file { 12 } else { 4 }, 4).to_int()
      let metadata_size = if file {
        header_size.max(signed(buffer, bytes.length() - 10, 4).to_int())
      } else {
        header_size
      }
      let metadata_size = if batches.is_empty() {
        metadata_size
      } else {
        metadata_size.max(304)
      }
      let exact = { ..limits, max_metadata_bytes: metadata_size, }
      assert_eq(write(exact, bytes.length(), batches), bytes)
      for
        (tighter, cap) in [
          (exact, bytes.length() - 1),
          ({ ..exact, max_metadata_bytes: metadata_size - 1, }, bytes.length()),
        ] {
        assert_true(
          (Ok(write(tighter, cap, batches)) catch { error => Err(error) })
          is Err(LimitExceeded(_)),
        )
      }
    }
    let bytes = write(limits, IPC_WRITE_MAX_BYTES, [batch])
    let decoded = if file {
      read_file(bytes, limits~)
    } else {
      read_stream(bytes, limits~)
    }
    let parent = decoded.batches[0].columns[0]
    assert_true(parent.is_physically_null(0L))
    let numbers = parent.children[0]
    assert_eq(
      numbers.buffers[0].as_bytes_view().to_owned(),
      b"\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00",
    )
    assert_eq(numbers.children[0].buffers[0].as_bytes_view().to_owned(), b"56")
    for
      tighter in [
        { ..limits, max_rows: 0L, },
        { ..limits, max_fields: 5, },
        { ..limits, max_depth: 2, },
        { ..limits, max_values_per_batch: 8L, },
        { ..limits, max_body_bytes: 39, },
        { ..limits, max_messages: 1, },
      ] {
      assert_true(
        (Ok(write(tighter, IPC_WRITE_MAX_BYTES, [batch])) catch {
          error => Err(error)
        })
        is Err(LimitExceeded(_)),
      )
    }
  }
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
test "Struct List and LargeList record preflight count six nodes and seven descriptors" {
  for (large, body) in [(false, 32), (true, 40)] {
    let batch = struct_list_budget_batch(large~)
    let limits = {
      ..ReadLimits::default(),
      max_metadata_bytes: 304,
      max_body_bytes: body,
    }
    let bytes = 312 + body
    let block = WireBytes::new(bytes).write_batch_frame(
      batch.columns,
      1L,
      limits,
    )
    assert_eq(block.metadata_size, 312L)
    assert_eq(block.body_size, body.to_int64())
    for
      (metadata, body, bytes) in [
        (303, body, bytes),
        (304, body - 1, bytes),
        (304, body, bytes - 1),
      ] {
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
