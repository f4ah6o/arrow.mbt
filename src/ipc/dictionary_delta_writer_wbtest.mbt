///|
fn delta_writer_batch(
  schema : @arrow.Schema,
  dictionaries : ReadOnlyArray[@arrow.ArrayData],
  indices : Bytes,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let columns = dictionaries.map(values => {
    @arrow.ArrayData::new(
      Dictionary(Int8, Utf8, true),
      indices.length().to_int64(),
      buffers=[@arrow.Buffer::new(indices).view()],
      dictionary=values,
    )
  })
  @arrow.RecordBatch::new(schema, columns)
}

///|
fn delta_writer_values(
  values : @arrow.ArrayData,
) -> Array[BytesView?] raise @arrow.ArrowError {
  let values = @arrow.BinaryArray::new(values)
  let result = []
  for i in 0L..<values.data.length {
    result.push(values.get(i).map(value => value.as_bytes_view()))
  }
  result
}

///|
fn check_delta_writer_output(
  input : Bytes,
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  limits : ReadLimits,
  expected : Array[(Int64, Bool, Int64)],
) -> Int64 raise {
  let view = @arrow.Buffer::new(input).view()
  let mut offset = 0
  let wire = []
  while frame_at(view, offset, limits) is Some(frame) {
    if frame.kind == 2L {
      wire.push(
        (
          frame.header.number(0, 8, 0L),
          frame.header.flag(2),
          frame.header.required_table(1).number(0, 8, 0L),
        ),
      )
    }
    offset = frame.next
  }
  assert_eq(wire, expected)
  let reader = StreamReader::new(view, limits~)
  assert_eq(reader.schema, schema)
  for batch in batches {
    let actual = reader.next().unwrap()
    assert_eq(actual.num_rows, batch.num_rows)
    for i, column in actual.columns {
      let source = batch.columns[i]
      assert_eq(column.data_type, source.data_type)
      assert_true(
        column.buffers[0].as_bytes_view() == source.buffers[0].as_bytes_view(),
      )
      for row in 0L..<column.length {
        assert_eq(
          column.is_physically_null(row),
          source.is_physically_null(row),
        )
      }
      assert_eq(
        delta_writer_values(column.dictionary.unwrap()),
        delta_writer_values(source.dictionary.unwrap()),
      )
    }
  }
  assert_true(reader.next() is None)
  reader.dictionary_copy_bytes_left
}

///|
test "delta writer shares exact cumulative copy budget across IDs and replacements" {
  let schema = delta_test_schema(fields=2)
  let one = delta_test_values([Some("abcdefgh")])
  let two = delta_test_values([Some("abcdefgh"), Some("abcdefgh")])
  let three = delta_test_values([
    Some("abcdefgh"),
    Some("abcdefgh"),
    Some("abcdefgh"),
  ])
  let other = delta_test_values([Some("ijklmnop")])
  let extended = delta_test_values([Some("ijklmnop"), Some("abcdefgh")])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    delta_writer_batch(schema, [one, one], b"\x00"),
    delta_writer_batch(schema, [two, one], b"\x00"),
    delta_writer_batch(schema, [three, one], b"\x00"),
    delta_writer_batch(schema, [other, two], b"\x00"),
    delta_writer_batch(schema, [extended, two], b"\x01"),
  ]
  // Both two-value merges cost 2 * (12 offsets + 16 data) = 56.
  // The intervening three-value merge would cost 80. The fallback spends 0.
  let limits = {
    ..ReadLimits::default(),
    max_rows: 3L,
    max_values_per_batch: 3L,
    max_body_bytes: 112,
    max_messages: 13,
  }
  for body_limit in [112, 111] {
    let limits = { ..limits, max_body_bytes: body_limit, }
    let input = write_stream_with_limits(
      schema,
      batches,
      limits,
      emit_deltas=true,
    )
    let right_delta = body_limit == 112
    let remaining = check_delta_writer_output(input, schema, batches, limits, [
      (0L, false, 1L),
      (1L, false, 1L),
      (0L, true, 1L),
      (0L, false, 3L),
      (0L, false, 1L),
      (1L, right_delta, if right_delta { 1L } else { 2L }),
      (0L, false, 2L),
    ])
    assert_eq(remaining, if right_delta { 0L } else { 55L })
  }
  for
    (limited, reason) in [
      ({ ..limits, max_messages: 12, }, "IPC writer message limit"),
      ({ ..limits, max_rows: 2L, }, "IPC writer dictionary row or value limit"),
      (
        { ..limits, max_values_per_batch: 2L, },
        "IPC writer dictionary row or value limit",
      ),
      ({ ..limits, max_body_bytes: 15, }, "IPC writer byte limit"),
    ] {
    let result = Ok(
      write_stream_with_limits(schema, batches, limited, emit_deltas=true),
    ) catch {
      error => Err(error)
    }
    assert_true(result is Err(LimitExceeded(actual)) && actual == reason)
  }
}

///|
test "delta writer counts normalized nulls and valid sliced bytes at the exact budget" {
  let schema = delta_test_schema()
  let empty = delta_test_values([])
  let base = delta_test_values([None, Some("")])
  // A sliced array with outside rows and 9 data bytes hidden by the null.
  let extended = @arrow.ArrayData::new(
    Utf8,
    5L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x1d").view(), 5L),
    buffers=[
      @arrow.Buffer::new(
        b"\x00\x00\x00\x00\x01\x00\x00\x00\x0a\x00\x00\x00\x0a\x00\x00\x00\x0f\x00\x00\x00\x10\x00\x00\x00",
      ).view(),
      @arrow.Buffer::new(b"x123456789abcdey").view(),
    ],
  ).slice(1L, 3L)
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    delta_writer_batch(schema, [base], b"\x01\x00"),
    delta_writer_batch(schema, [extended], b"\x02\x01\x00"),
    delta_writer_batch(schema, [extended], b""),
    delta_writer_batch(schema, [empty], b""),
  ]
  // 16 offset bytes + 5 valid data bytes + 1 bitmap byte. Neither
  // the padded buffers nor the bytes hidden by nulls count for the merge.
  for body_limit in [44, 43] {
    let limits = { ..ReadLimits::default(), max_body_bytes: body_limit, }
    let input = write_stream_with_limits(
      schema,
      batches,
      limits,
      emit_deltas=true,
    )
    let delta = body_limit == 44
    assert_eq(
      check_delta_writer_output(input, schema, batches, limits, [
        (0L, false, 2L),
        (0L, delta, if delta { 1L } else { 3L }),
        (0L, false, 0L),
      ]),
      if delta {
        0L
      } else {
        43L
      },
    )
  }
}

///|
test "delta writer uses an emitted empty base and preserves zero-row dictionary snapshots" {
  let schema = delta_test_schema()
  let limits = ReadLimits::default()
  let empty = delta_test_values([])
  let null = delta_test_values([None])
  let valid = delta_test_values([Some("")])
  let repeated = delta_test_values([Some("outside"), Some(""), Some("")]).slice(
    1L, 2L,
  )
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    delta_writer_batch(schema, [empty], b""),
    delta_writer_batch(schema, [empty], b""),
    delta_writer_batch(schema, [null], b""),
    delta_writer_batch(schema, [valid], b"\x00"),
    delta_writer_batch(schema, [repeated], b"\x01\x00"),
    delta_writer_batch(schema, [valid], b""),
  ]
  let input = write_stream_with_dictionary_deltas(schema, batches)
  ignore(
    check_delta_writer_output(input, schema, batches, limits, [
      (0L, false, 0L),
      (0L, true, 1L),
      (0L, false, 1L),
      (0L, true, 1L),
      (0L, false, 1L),
    ]),
  )
  let no_batches = write_stream_with_dictionary_deltas(schema, [])
  assert_eq(no_batches, write_stream(schema, []))
  ignore(check_delta_writer_output(no_batches, schema, [], limits, []))
  let default = write_stream(schema, batches)
  ignore(
    check_delta_writer_output(default, schema, batches, limits, [
      (0L, false, 0L),
      (0L, false, 1L),
      (0L, false, 1L),
      (0L, false, 2L),
      (0L, false, 1L),
    ]),
  )
}
