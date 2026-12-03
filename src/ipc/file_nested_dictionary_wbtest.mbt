///|
fn nested_file_buffer(bytes : Bytes) -> @arrow.BufferView {
  @arrow.Buffer::new(bytes).view()
}

///|
fn nested_file_values() -> @arrow.ArrayData raise @arrow.ArrowError {
  // The selected values are "", null, and "x". The null has backing bytes.
  @arrow.ArrayData::new(
    Utf8,
    5L,
    validity=@arrow.Bitmap::new(nested_file_buffer(b"\x1b"), 5L),
    buffers=[
      nested_file_buffer(
        b"\x00\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00\x04\x00\x00\x00",
      ),
      nested_file_buffer(b"p?xs"),
    ],
  ).slice(1L, 3L)
}

///|
fn nested_file_sliced_batch(
  words : @arrow.ArrayData,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let dictionary : @arrow.DataType = Dictionary(UInt8, Utf8, true)
  let leaf = @arrow.ArrayData::new(
    dictionary,
    10L,
    buffers=[nested_file_buffer(b"\x00\x00\x00\x00\x02\x01\x00\x7f\x00\x00")],
    validity=@arrow.Bitmap::new(nested_file_buffer(b"\x7f\x03"), 10L),
    dictionary=words,
  ).slice(2L, 8L)
  let sibling = @arrow.ArrayData::new(Integer(Int8), 10L, buffers=[
    nested_file_buffer(b"abcdefghij"),
  ]).slice(1L, 9L)
  let records : @arrow.DataType = Struct([
    @arrow.Field::new("state", dictionary),
    @arrow.Field::new("size", sibling.data_type),
  ])
  let child = @arrow.ArrayData::new(
    records,
    6L,
    children=[leaf, sibling],
    validity=@arrow.Bitmap::new(nested_file_buffer(b"\x3b"), 6L),
  ).slice(1L, 5L)
  let list : @arrow.DataType = List(@arrow.Field::new("record", records))
  let parent = @arrow.ArrayData::new(
    list,
    5L,
    buffers=[
      nested_file_buffer(
        b"\x00\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00",
      ),
    ],
    children=[child],
    validity=@arrow.Bitmap::new(nested_file_buffer(b"\x1b"), 5L),
  ).slice(1L, 3L)
  @arrow.RecordBatch::new(
    @arrow.Schema::new([@arrow.Field::new("events", list)]),
    [parent],
  )
}

///|
test "File writes separate List Struct leaf and dictionary slices" {
  let batch = nested_file_sliced_batch(nested_file_values())
  let equivalent = nested_file_sliced_batch(
    delta_test_values([Some(""), None, Some("x")]),
  )
  let bytes = write_file(batch.schema, [
    batch,
    equivalent,
    equivalent.slice(2L, 1L),
    equivalent.slice(0L, 0L),
  ])
  let file = FileReader::new(nested_file_buffer(bytes))
  assert_eq(file.num_batches(), 4)
  assert_eq(file.get_batch(3).num_rows, 0L)
  let empty = file.get_batch(2).columns[0].children[0]
  assert_eq(empty.length, 0L)
  assert_eq(empty.children[0].dictionary.unwrap().length, 3L)
  for index in [1, 0] {
    let list = file.get_batch(index).columns[0]
    assert_eq(list.validity.unwrap().get(1L), Some(false))
    assert_eq(
      list.buffers[0].as_bytes_view().to_owned(),
      b"\x00\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x04\x00\x00\x00",
    )
    let records = list.children[0]
    // First Struct is NULL and the last two Structs sit under the NULL List.
    assert_eq(records.validity.unwrap().get(0L), Some(false))
    assert_eq(
      records.children[1].buffers[0].as_bytes_view().to_owned(),
      b"defg",
    )
    let leaf = records.children[0]
    assert_eq(leaf.buffers[0].as_bytes_view().to_owned(), b"\x02\x01\x00\x7f")
    assert_false(leaf.is_physically_null(1L))
    assert_true(leaf.is_logically_null(1L))
    assert_false(leaf.is_logically_null(2L))
    assert_true(leaf.is_physically_null(3L))
    let words = leaf.dictionary.unwrap()
    let strings = @arrow.StringArray::new(words)
    assert_eq(strings.get(0L), Some(""))
    assert_eq(strings.get(1L), None)
    assert_eq(strings.get(2L), Some("x"))
    assert_eq(words.buffers[1].as_bytes_view().to_owned(), b"?x")
  }
}

///|
test "File enforces stable nested dictionaries even with no visible references" {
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
      (Ok(write_file(batch.schema, [batch, selected])) catch {
        error => Err(error)
      })
      is Err(
        Unsupported("IPC writer requires stable dictionaries across batches"),
      ),
    )
  }
}

///|
test "File preflights selected nested rows, dictionary frames and complete wire size" {
  let batch = nested_file_sliced_batch(nested_file_values())
  let schema = batch.schema
  let words = batch.columns[0].children[0].children[0].dictionary.unwrap()
  let limits = {
    ..ReadLimits::default(),
    max_fields: 4,
    max_depth: 3,
    max_rows: 3L,
    max_values_per_batch: 15L,
    max_messages: 4,
    max_body_bytes: 56,
  }
  let frame_limit = 184
  assert_eq(
    preflight_batch_size([words], 184, 32, IPC_DICTIONARY_METADATA_BASE),
    224L,
  )
  let dict_output = WireBytes::new(224)
  let block = dict_output.write_batch_frame(
    [words],
    3L,
    limits,
    dictionary_id=1L,
  )
  assert_eq(block.metadata_size, 192L)
  assert_eq(block.body_size, 32L)
  for (metadata_limit, body_limit) in [(frame_limit - 1, 32), (frame_limit, 31)] {
    assert_true(
      (Ok(
        preflight_batch_size(
          [words],
          metadata_limit,
          body_limit,
          IPC_DICTIONARY_METADATA_BASE,
        ),
      ) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [batch, batch]
  let bytes = write_file_with_limits(schema, batches, [], limits)
  let output_limit = bytes.length()
  assert_eq(
    write_file_with_limits(schema, batches, [], limits, output_limit~),
    bytes,
  )
  for
    tighter in [
      { ..limits, max_fields: 3, },
      { ..limits, max_depth: 2, },
      { ..limits, max_rows: 2L, },
      { ..limits, max_values_per_batch: 14L, },
      { ..limits, max_messages: 3, },
      { ..limits, max_body_bytes: 55, },
      { ..limits, max_metadata_bytes: 271, },
    ] {
    assert_true(
      (Ok(write_file_with_limits(schema, batches, [], tighter)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
  }
  assert_true(
    (Ok(
      write_file_with_limits(
        schema,
        batches,
        [],
        limits,
        output_limit=output_limit - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
  assert_true(
    (Ok(
      write_file_with_limits(schema, [batch.slice(0L, 0L)], [], {
        ..limits,
        max_values_per_batch: 2L,
      }),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer dictionary row or value limit")),
  )
}

///|
test "File emits an empty dictionary for a present all-NULL index leaf" {
  let words = delta_test_values([])
  let dictionary : @arrow.DataType = Dictionary(Int16, Utf8, false)
  let leaf = @arrow.ArrayData::new(
    dictionary,
    1L,
    buffers=[nested_file_buffer(b"\x34\x12")],
    validity=@arrow.Bitmap::new(nested_file_buffer(b"\x00"), 1L),
    dictionary=words,
  )
  let record : @arrow.DataType = Struct([@arrow.Field::new("state", dictionary)])
  let child = @arrow.ArrayData::new(record, 1L, children=[leaf])
  let kind : @arrow.DataType = List(@arrow.Field::new("record", record))
  let column = @arrow.ArrayData::new(
    kind,
    1L,
    buffers=[nested_file_buffer(b"\x00\x00\x00\x00\x01\x00\x00\x00")],
    children=[child],
  )
  let schema = @arrow.Schema::new([@arrow.Field::new("events", kind)])
  let batch = @arrow.RecordBatch::new(schema, [column])
  let limits = { ..ReadLimits::default(), max_messages: 3, }
  let bytes = write_file_with_limits(schema, [batch], [], limits)
  assert_true(
    (Ok(
      write_file_with_limits(schema, [batch], [], { ..limits, max_messages: 2, }),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer message limit")),
  )
  let result = FileReader::new(nested_file_buffer(bytes)).get_batch(0)
  let leaf = result.columns[0].children[0].children[0]
  assert_true(leaf.is_physically_null(0L))
  assert_eq(leaf.buffers[0].as_bytes_view().to_owned(), b"\x34\x12")
  assert_eq(leaf.dictionary.unwrap().length, 0L)
}
