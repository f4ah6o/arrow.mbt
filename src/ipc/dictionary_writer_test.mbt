///|
fn dictionary_test_values(
  values : ReadOnlyArray[String?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let builder = @arrow.ArrayBuilder::new(Utf8)
  for value in values {
    builder.append(value.map(text => @arrow.Scalar::Text(text)))
  }
  builder.finish()
}

///|
fn dictionary_test_batch(
  schema : @arrow.Schema,
  dictionaries : ReadOnlyArray[@arrow.ArrayData],
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let columns = ReadOnlyArray::makei(dictionaries.length(), index => {
    @arrow.ArrayData::new(
      schema.fields[index].data_type,
      5L,
      buffers=[@arrow.Buffer::new(b"\x02\x00\xff\x01\x02").view()],
      validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x1b").view(), 5L),
      dictionary=dictionaries[index],
    )
  })
  @arrow.RecordBatch::new(schema, columns)
}

///|
test "dictionary writer compares sliced values and rebases sliced index validity" {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("cat", Dictionary(UInt8, Utf8, true)),
    @arrow.Field::new("cat", Dictionary(UInt8, Utf8, true)),
  ])
  let a = dictionary_test_values([
    Some("before"),
    Some("日本語"),
    None,
    Some(""),
    Some("after"),
  ]).slice(1L, 3L)
  let b = dictionary_test_values([
    Some("日本語"),
    None,
    Some(""),
    Some("extra"),
  ]).slice(0L, 3L)
  let first = dictionary_test_batch(schema, [a, b]).slice(1L, 3L)
  let second = dictionary_test_batch(schema, [b, a]).slice(2L, 3L)
  let empty = first.slice(2L, 0L)
  for file in [false, true] {
    let batches : ReadOnlyArray[@arrow.RecordBatch] = [empty, first, second]
    let result = if file {
      @ipc.read_file(@ipc.write_file(schema, batches))
    } else {
      @ipc.read_stream(@ipc.write_stream(schema, batches))
    }
    assert_true(result.schema == schema)
    assert_eq(result.batches.length(), 3)
    assert_eq(result.batches[0].num_rows, 0L)
    for batch_index, expected in batches {
      let batch = result.batches[batch_index]
      assert_eq(batch.num_rows, expected.num_rows)
      for field_index, column in batch.columns {
        let source = expected.columns[field_index]
        assert_true(
          column.buffers[0].as_bytes_view() ==
          source.buffers[0]
          .slice(source.offset.to_int(), source.length.to_int())
          .as_bytes_view(),
        )
        for index in 0L..<column.length {
          assert_eq(
            column.is_physically_null(index),
            source.is_physically_null(index),
          )
          assert_eq(
            column.is_logically_null(index),
            source.is_logically_null(index),
          )
        }
        let values = @arrow.StringArray::new(column.dictionary.unwrap())
        assert_eq(values.data.length, 3L)
        assert_eq(values.get(0L), Some("日本語"))
        assert_eq(values.get(1L), None)
        assert_eq(values.get(2L), Some(""))
      }
    }
  }
}

///|
test "stream replaces the active dictionary independently for each field" {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("cat", Dictionary(UInt8, Utf8, true)),
    @arrow.Field::new("cat", Dictionary(UInt8, Utf8, true)),
  ])
  let a = dictionary_test_values([Some("日本語"), None, Some("")])
  let b = dictionary_test_values([Some(""), Some("日本語"), None])
  let b_slice = dictionary_test_values([
    Some("outside"),
    Some(""),
    Some("日本語"),
    None,
  ]).slice(1L, 3L)
  let first = dictionary_test_batch(schema, [a, a])
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    first,
    dictionary_test_batch(schema, [b, a]).slice(1L, 3L),
    dictionary_test_batch(schema, [b_slice, b]).slice(2L, 0L),
    dictionary_test_batch(schema, [a, b]),
    first,
  ]
  let result = @ipc.read_stream(@ipc.write_stream(schema, batches))
  assert_true(result.schema == schema)
  assert_eq(result.batches.length(), batches.length())
  for batch_index, batch in result.batches {
    let expected = batches[batch_index]
    assert_eq(batch.num_rows, expected.num_rows)
    for field_index, column in batch.columns {
      let source = expected.columns[field_index]
      assert_eq(
        column.buffers[0].as_bytes_view(),
        source.buffers[0]
        .slice(source.offset.to_int(), source.length.to_int())
        .as_bytes_view(),
      )
      for index in 0L..<column.length {
        assert_eq(column.is_physically_null(index), source.is_physically_null(index))
        assert_eq(column.is_logically_null(index), source.is_logically_null(index))
      }
      let values = @arrow.StringArray::new(column.dictionary.unwrap())
      let expected_values = @arrow.StringArray::new(source.dictionary.unwrap())
      assert_eq(values.data.length, expected_values.data.length)
      for index in 0L..<values.data.length {
        assert_eq(values.get(index), expected_values.get(index))
      }
    }
  }
}

///|
test "file rejects changes to either dictionary field, including in zero-row batches" {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("cat", Dictionary(UInt8, Utf8, false)),
    @arrow.Field::new("cat", Dictionary(UInt8, Utf8, false)),
  ])
  let values = dictionary_test_values([Some("x"), None, Some("")])
  let first = dictionary_test_batch(schema, [values, values])
  for
    changed in [
      dictionary_test_values([Some("x"), Some(""), None]),
      dictionary_test_values([Some("x"), None, Some(""), Some("extension")]),
      dictionary_test_values([Some("x"), Some(""), Some("")]),
    ] {
    let left = dictionary_test_batch(schema, [changed, values])
    let right = dictionary_test_batch(schema, [values, changed])
    let scenarios : ReadOnlyArray[ReadOnlyArray[@arrow.RecordBatch]] = [
      [first, left],
      [first, right],
      [first, right.slice(0L, 0L)],
    ]
    for batches in scenarios {
      let result = Ok(@ipc.write_file(schema, batches)) catch {
        error => Err(error)
      }
      assert_true(
        result
        is Err(
          Unsupported(
            "IPC writer requires stable dictionaries across batches",
          ),
        ),
      )
    }
  }
}
