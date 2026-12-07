///|
fn list_dictionary_writer_batch(
  words : @arrow.ArrayData,
) -> @arrow.RecordBatch raise @arrow.ArrowError {
  let dictionary : @arrow.DataType = Dictionary(UInt8, Utf8, true)
  let kind : @arrow.DataType = List(@arrow.Field::new("element", dictionary))
  let schema = @arrow.Schema::new([@arrow.Field::new("tags", kind)])
  let child = @arrow.ArrayData::new(
    dictionary,
    4L,
    offset=1L,
    buffers=[@arrow.Buffer::new(b"\xff\x00\x01\x7f\x00").view()],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x17").view(), 5L),
    dictionary=words,
  )
  @arrow.RecordBatch::new(schema, [
    @arrow.ArrayData::new(
      kind,
      3L,
      buffers=[
        @arrow.Buffer::new(
          b"\x00\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x04\x00\x00\x00",
        ).view(),
      ],
      validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x05").view(), 3L),
      children=[child],
    ),
  ])
}

///|
fn write_list_dictionary_test(
  schema : @arrow.Schema,
  batches : ReadOnlyArray[@arrow.RecordBatch],
  limits : ReadLimits,
  file : Bool,
  output_limit~ : Int32 = IPC_WRITE_MAX_BYTES,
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

///|
test "List dictionary writer preserves independent List, child and dictionary offsets" {
  let words = delta_test_values([Some("prefix"), Some("web"), Some("etl")])
  let batch = list_dictionary_writer_batch(words.slice(1L, 2L))
  let same = list_dictionary_writer_batch(
    delta_test_values([Some("web"), Some("etl")]),
  )
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(2L, 0L),
    same.slice(1L, 2L),
  ]
  for file in [true, false] {
    let bytes = write_list_dictionary_test(
      batch.schema,
      batches,
      ReadLimits::default(),
      file,
    )
    let decoded = if file {
      let reader = FileReader::new(@arrow.Buffer::new(bytes).view())
      assert_eq(reader.schema, batch.schema)
      ReadOnlyArray::makei(reader.num_batches(), i => reader.get_batch(i))
    } else {
      let stream = read_stream(bytes)
      assert_eq(stream.schema, batch.schema)
      stream.batches
    }
    assert_eq(decoded[0].num_rows, 0L)
    assert_eq(decoded[0].columns[0].children[0].dictionary.unwrap().length, 2L)
    let list = decoded[1].columns[0]
    assert_true(list.is_physically_null(0L))
    assert_false(list.is_physically_null(1L))
    assert_eq(
      list.buffers[0].as_bytes_view().to_owned(),
      b"\x00\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00",
    )
    let child = list.children[0]
    assert_eq(child.buffers[0].as_bytes_view().to_owned(), b"\x01\x7f\x00")
    assert_false(child.is_physically_null(0L))
    assert_true(child.is_physically_null(1L))
    let values = @arrow.StringArray::new(child.dictionary.unwrap())
    assert_eq(values.get(0L), Some("web"))
    assert_eq(values.get(1L), Some("etl"))
  }
}

///|
test "List dictionary writer preflights the selected indices and complete dictionary" {
  let batch = list_dictionary_writer_batch(
    delta_test_values([Some("web"), Some("etl")]),
  ).slice(1L, 2L)
  let schema = batch.schema
  let limits = {
    ..ReadLimits::default(),
    max_fields: 2,
    max_depth: 2,
    max_rows: 2L,
    max_values_per_batch: 5L,
    max_messages: 3,
    max_body_bytes: 40,
  }
  for file in [true, false] {
    let bytes = write_list_dictionary_test(schema, [batch], limits, file)
    let output_limit = bytes.length()
    assert_eq(
      write_list_dictionary_test(schema, [batch], limits, file, output_limit~),
      bytes,
    )
    for
      tighter in [
        { ..limits, max_fields: 1, },
        { ..limits, max_depth: 1, },
        { ..limits, max_rows: 1L, },
        { ..limits, max_values_per_batch: 4L, },
        { ..limits, max_messages: 2, },
        { ..limits, max_body_bytes: 39, },
        { ..limits, max_metadata_bytes: 191, },
      ] {
      assert_true(
        (Ok(write_list_dictionary_test(schema, [batch], tighter, file)) catch {
          error => Err(error)
        })
        is Err(LimitExceeded(_)),
      )
    }
    assert_true(
      (Ok(
        write_list_dictionary_test(
          schema,
          [batch],
          limits,
          file,
          output_limit=output_limit - 1,
        ),
      ) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    let empty = batch.slice(1L, 0L)
    assert_true(
      (Ok(
        write_list_dictionary_test(
          schema,
          [empty],
          { ..limits, max_values_per_batch: 1L, },
          file,
        ),
      ) catch {
        error => Err(error)
      })
      is Err(LimitExceeded("IPC writer dictionary row or value limit")),
    )
  }
}

///|
test "ordinary Stream preflights a List dictionary replacement on a zero-row batch" {
  let a = list_dictionary_writer_batch(
    delta_test_values([Some("web"), Some("etl")]),
  ).slice(0L, 0L)
  let b = list_dictionary_writer_batch(
    delta_test_values([Some("01234567890123456789012345678901"), None]),
  ).slice(1L, 0L)
  let schema = a.schema
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [a, b]
  // The replacement body has 8 bytes of validity, 16 of offsets and 32 of data.
  let limits = { ..ReadLimits::default(), max_messages: 5, max_body_bytes: 56, }
  let bytes = write_list_dictionary_test(schema, batches, limits, false)
  assert_eq(
    write_list_dictionary_test(
      schema,
      batches,
      limits,
      false,
      output_limit=bytes.length(),
    ),
    bytes,
  )
  let stream = read_stream(bytes)
  assert_eq(stream.batches.map(batch => batch.num_rows), [0L, 0L])
  let words = stream.batches[1].columns[0].children[0].dictionary.unwrap()
  assert_true(
    same_dictionary(words, b.columns[0].children[0].dictionary.unwrap()),
  )
  let tighter = { ..limits, max_messages: 4, max_body_bytes: 55, }
  ignore(write_list_dictionary_test(schema, [a, a], tighter, false))
  for
    (tighter, reason) in [
      ({ ..limits, max_messages: 4, }, "IPC writer message limit"),
      (
        { ..limits, max_body_bytes: 55, },
        "IPC writer batch body or buffer limit",
      ),
    ] {
    assert_true(
      (Ok(write_list_dictionary_test(schema, batches, tighter, false)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(message)) &&
      message == reason,
    )
  }
  assert_true(
    (Ok(
      write_list_dictionary_test(
        schema,
        batches,
        limits,
        false,
        output_limit=bytes.length() - 1,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(LimitExceeded("IPC writer byte limit")),
  )
}

///|
test "List dictionary writer validates dictionary values even with no selected indices" {
  let malformed = @arrow.ArrayData::new(Utf8, 2L, buffers=[
    @arrow.Buffer::new(b"\x00\x00\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00").view(),
    @arrow.Buffer::new(b"a\xff").view(),
  ])
  let batch = list_dictionary_writer_batch(malformed).slice(1L, 0L)
  for file in [true, false] {
    let limited = { ..ReadLimits::default(), max_body_bytes: 15, }
    assert_true(
      (Ok(write_list_dictionary_test(batch.schema, [batch], limited, file)) catch {
        error => Err(error)
      })
      is Err(LimitExceeded(_)),
    )
    assert_true(
      (Ok(
        write_list_dictionary_test(
          batch.schema,
          [batch],
          ReadLimits::default(),
          file,
        ),
      ) catch {
        error => Err(error)
      })
      is Err(Invalid(_)),
    )
  }
}

///|
test "List dictionary writer does not enable other list topologies" {
  let item = @arrow.Field::new("element", Dictionary(Int32, Utf8, false))
  let supported = @arrow.Field::new("tags", List(item))
  let nested : Array[@arrow.DataType] = [
    LargeList(item),
    FixedSizeList(item, 1),
    List(@arrow.Field::new("inner", List(item))),
    Struct([@arrow.Field::new("inner", List(item))]),
  ]
  for kind in nested {
    let schema = @arrow.Schema::new([
      supported,
      @arrow.Field::new("other", kind),
    ])
    for file in [true, false] {
      assert_true(
        (Ok(write_list_dictionary_test(schema, [], ReadLimits::default(), file)) catch {
          error => Err(error)
        })
        is Err(Unsupported(_)),
      )
    }
  }
}
