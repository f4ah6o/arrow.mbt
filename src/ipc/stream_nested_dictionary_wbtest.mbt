///|
test "ordinary Stream writes one stable dictionary for separate nested slices" {
  let batch = nested_file_sliced_batch(nested_file_values())
  let equivalent = nested_file_sliced_batch(
    delta_test_values([Some(""), None, Some("x")]),
  )
  let input = write_stream(batch.schema, [
    batch.slice(0L, 0L),
    batch,
    equivalent,
    equivalent.slice(2L, 1L),
  ])
  let stream = read_stream(input)
  assert_eq(stream.schema, batch.schema)
  assert_eq(stream.batches.length(), 4)
  let zero = stream.batches[0].columns[0].children[0].children[0]
  assert_eq(zero.length, 0L)
  assert_true(same_dictionary(zero.dictionary.unwrap(), nested_file_values()))
  for index in [1, 2] {
    let list = stream.batches[index].columns[0]
    assert_true(list.is_physically_null(1L))
    let records = list.children[0]
    assert_true(records.is_physically_null(0L))
    assert_eq(records.children[1].buffers[0].as_bytes_view(), b"defg"[:])
    let leaf = records.children[0]
    assert_eq(leaf.buffers[0].as_bytes_view(), b"\x02\x01\x00\x7f"[:])
    assert_false(leaf.is_physically_null(1L))
    assert_true(leaf.is_logically_null(1L))
    assert_true(leaf.is_physically_null(3L))
    assert_eq(leaf.dictionary.unwrap().buffers[1].as_bytes_view(), b"?x"[:])
  }
  assert_eq(stream.batches[3].columns[0].children[0].length, 0L)
}

///|
test "ordinary Stream validates and compares dictionaries under empty ancestors" {
  let batch = nested_file_sliced_batch(nested_file_values())
  let changed = nested_file_sliced_batch(
    delta_test_values([None, Some(""), Some("x")]),
  )
  for
    selected in [
      changed,
      changed.slice(1L, 1L),
      changed.slice(2L, 1L),
      changed.slice(0L, 0L),
    ] {
    assert_true(
      (Ok(write_stream(batch.schema, [batch, selected])) catch {
        error => Err(error)
      })
      is Err(
        Unsupported("IPC writer requires stable dictionaries across batches"),
      ),
    )
  }
  let invalid = @arrow.ArrayData::new(Utf8, 3L, buffers=[
    nested_file_buffer(
      b"\x00\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00",
    ),
    nested_file_buffer(b"\xff"),
  ])
  let zero = nested_file_sliced_batch(invalid).slice(0L, 0L)
  assert_true(
    (Ok(write_stream(zero.schema, [zero])) catch { error => Err(error) })
    is Err(Invalid(_)),
  )
}

///|
test "ordinary Stream preflights nested record and dictionary frames" {
  let batch = nested_file_sliced_batch(nested_file_values())
  let schema = batch.schema
  let limits = {
    ..ReadLimits::default(),
    max_rows: 3L,
    max_values_per_batch: 15L,
    max_messages: 4,
    max_body_bytes: 56,
  }
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [batch, batch]
  let input = write_stream_with_limits(
    schema,
    batches,
    limits,
    emit_deltas=false,
  )
  assert_eq(
    write_stream_with_limits(
      schema,
      batches,
      limits,
      emit_deltas=false,
      output_limit=input.length(),
    ),
    input,
  )
  for
    tighter in [
      { ..limits, max_rows: 2L, },
      { ..limits, max_values_per_batch: 14L, },
      { ..limits, max_messages: 3, },
      { ..limits, max_body_bytes: 55, },
      { ..limits, max_metadata_bytes: 271, },
    ] {
    assert_true(
      (Ok(write_stream_with_limits(schema, batches, tighter, emit_deltas=false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
  assert_true(
    (Ok(
      write_stream_with_limits(
        schema,
        batches,
        limits,
        emit_deltas=false,
        output_limit=input.length() - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  let zero : ReadOnlyArray[@arrow.RecordBatch] = [batch.slice(0L, 0L)]
  for
    tighter in [
      { ..limits, max_rows: 2L, },
      { ..limits, max_values_per_batch: 2L, },
      { ..limits, max_body_bytes: 31, },
    ] {
    assert_true(
      (Ok(write_stream_with_limits(schema, zero, tighter, emit_deltas=false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
}

///|
test "ordinary Stream counts top-level replacements with nested dictionaries" {
  let nested = nested_file_sliced_batch(nested_file_values()).slice(0L, 0L)
  let kind : @arrow.DataType = Dictionary(Int8, Utf8, false)
  let schema = @arrow.Schema::new([
    nested.schema.fields[0],
    @arrow.Field::new("top", kind),
  ])
  let make_batch = (words : @arrow.ArrayData) => {
    let top = @arrow.ArrayData::new(
      kind,
      0L,
      buffers=[nested_file_buffer(b"")],
      dictionary=words,
    )
    @arrow.RecordBatch::new(schema, [nested.columns[0], top])
  }
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    make_batch(delta_test_values([])),
    make_batch(delta_test_values([Some("new")])),
  ]
  let limits = { ..ReadLimits::default(), max_messages: 6, }
  let output = write_stream_with_limits(
    schema,
    batches,
    limits,
    emit_deltas=false,
  )
  let stream = read_stream(output)
  assert_eq(stream.batches[0].columns[1].dictionary.unwrap().length, 0L)
  assert_eq(stream.batches[1].columns[1].dictionary.unwrap().length, 1L)
  assert_true(
    (Ok(
      write_stream_with_limits(
        schema,
        batches,
        { ..limits, max_messages: 5, },
        emit_deltas=false,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer message limit")),
  )
  assert_true(
    (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
      error => Err(error)
    })
    is Err(Unsupported(_)),
  )
}
