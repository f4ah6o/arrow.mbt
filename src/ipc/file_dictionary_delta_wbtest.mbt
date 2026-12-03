///|
fn delta_test_file(schema : @arrow.Schema) -> WireBytes raise @arrow.ArrowError {
  let output = new_ipc_output()
  output.append(b"ARROW1\x00\x00"[:])
  ignore(
    output.write_batches(
      schema,
      [],
      ReadLimits::default(),
      allow_replacement=false,
    ),
  )
  output
}

///|
fn WireBytes::finish_delta_test_file(
  self : WireBytes,
  schema : @arrow.Schema,
  dictionaries : Array[WrittenBlock],
  records : Array[WrittenBlock],
) -> Bytes raise @arrow.ArrowError {
  let limits = ReadLimits::default()
  self.write_eos()
  let footer = WireBytes::new(limits.max_metadata_bytes)
  footer.write_footer(schema, { dictionaries, records, }, [], limits)
  self.append_wire(footer)
  self.number(4, footer.bytes.length().to_int64())
  self.append(b"ARROW1"[:])
  Bytes::from_array(self.bytes[:])
}

///|
fn WireBytes::test_dictionary_block(
  self : WireBytes,
  id : Int64,
  values : @arrow.ArrayData,
  is_delta~ : Bool = false,
) -> WrittenBlock raise @arrow.ArrowError {
  self.write_batch_frame(
    [values],
    values.length,
    ReadLimits::default(),
    dictionary_id=id,
    is_delta~,
  )
}

///|
test "File applies dictionaries in footer order and shares the final values across batches" {
  let schema = delta_test_schema(fields=2)
  let output = delta_test_file(schema)
  let left = delta_test_values([Some("a"), Some("b"), None])
  let right = delta_test_values([Some("x"), Some("日本語")])
  let write_record = (indices : Bytes) => {
    let columns = ReadOnlyArray::makei(2, i => {
      @arrow.ArrayData::new(
        Dictionary(Int8, Utf8, true),
        1L,
        buffers=[@arrow.Buffer::new(indices).view().slice(i, 1)],
        dictionary=if i == 0 { left } else { right },
      )
    })
    output.write_batch_frame(columns, 1L, ReadLimits::default())
  }
  // The first physical dictionary frame is the last update in the footer.
  let last_left = output.test_dictionary_block(
    0L,
    delta_test_values([None]),
    is_delta=true,
  )
  let first_record = write_record(b"\x02\x01")
  let base_left = output.test_dictionary_block(
    0L,
    delta_test_values([Some("a")]),
  )
  let base_right = output.test_dictionary_block(
    1L,
    delta_test_values([Some("x")]),
  )
  let second_record = write_record(b"\x01\x00")
  let first_left = output.test_dictionary_block(
    0L,
    delta_test_values([Some("b")]),
    is_delta=true,
  )
  let tail_right = output.test_dictionary_block(
    1L,
    delta_test_values([Some("日本語")]),
    is_delta=true,
  )
  let input = output.finish_delta_test_file(
    schema,
    [base_left, base_right, first_left, tail_right, last_left],
    [first_record, second_record],
  )
  let reader = FileReader::new(@arrow.Buffer::new(input).view())
  assert_eq(reader.num_batches(), 2)
  for (index, indices) in [(1, b"\x01\x00"), (0, b"\x02\x01")] {
    let batch = reader.get_batch(index)
    for column_index, column in batch.columns {
      let expected = if column_index == 0 { left } else { right }
      assert_true(same_dictionary(column.dictionary.unwrap(), expected))
      assert_eq(column.buffers[0].get(0), Some(indices[column_index]))
    }
  }
}

///|
test "File dictionary delta limits include combined rows, normalized bytes and copies across IDs" {
  let schema = delta_test_schema(fields=2)
  let output = delta_test_file(schema)
  let value = delta_test_values([Some("abcdefgh")])
  let blocks = [
    output.test_dictionary_block(0L, value),
    output.test_dictionary_block(1L, value),
    output.test_dictionary_block(0L, value, is_delta=true),
    output.test_dictionary_block(1L, value, is_delta=true),
    output.test_dictionary_block(0L, delta_test_values([]), is_delta=true),
  ]
  let input = output.finish_delta_test_file(schema, blocks, [])
  // Each merge copies 12 offset bytes and 16 value bytes twice.
  // The final, zero-row delta is validated with no remaining copy budget.
  let limits = {
    ..ReadLimits::default(),
    max_rows: 2L,
    max_values_per_batch: 2L,
    max_body_bytes: 112,
  }
  ignore(read_file(input, limits~))
  for
    (limited, reason) in [
      ({ ..limits, max_rows: 1L, }, "IPC dictionary delta row or value limit"),
      (
        { ..limits, max_values_per_batch: 1L, },
        "IPC dictionary delta row or value limit",
      ),
      (
        { ..limits, max_body_bytes: 27, },
        "IPC dictionary delta normalized byte limit",
      ),
      (
        { ..limits, max_body_bytes: 111, },
        "IPC File dictionary delta copy limit",
      ),
    ] {
    let result = Ok(read_file(input, limits=limited)) catch {
      error => Err(error)
    }
    assert_true(result is Err(LimitExceeded(actual)) && actual == reason)
  }
}

///|
test "File zero-row dictionary delta retains the borrowed base buffers" {
  let schema = delta_test_schema()
  let output = delta_test_file(schema)
  let values = delta_test_values([Some("a"), None])
  let base = output.test_dictionary_block(0L, values)
  let empty = output.test_dictionary_block(
    0L,
    delta_test_values([]),
    is_delta=true,
  )
  let record = output.delta_test_record(values, b"\x01")
  let input = output.finish_delta_test_file(schema, [base, empty], [record])
  let reader = FileReader::new(@arrow.Buffer::new(input).view())
  let column = reader.get_batch(0).columns[0]
  assert_true(column.is_logically_null(0L))
  let dictionary = column.dictionary.unwrap()
  assert_true(same_dictionary(dictionary, values))
  for buffer in dictionary.buffers {
    assert_true(physical_equal(buffer.as_bytes_view().data(), input))
  }
}

///|
test "File rejects a delta before its footer base and a second full dictionary after a delta" {
  let schema = delta_test_schema()
  let value = delta_test_values([Some("a")])
  let output = delta_test_file(schema)
  let base = output.test_dictionary_block(0L, value)
  let delta = output.test_dictionary_block(0L, value, is_delta=true)
  let input = output.finish_delta_test_file(schema, [delta, base], [])
  let result = Ok(read_file(input)) catch { error => Err(error) }
  assert_true(result is Err(Invalid("missing IPC dictionary base for delta")))

  let output = delta_test_file(schema)
  let blocks = [
    output.test_dictionary_block(0L, value),
    output.test_dictionary_block(0L, value, is_delta=true),
    output.test_dictionary_block(0L, value),
  ]
  let input = output.finish_delta_test_file(schema, blocks, [])
  let result = Ok(read_file(input)) catch { error => Err(error) }
  assert_true(
    result is Err(Invalid("IPC File contains replacement dictionaries")),
  )
}
