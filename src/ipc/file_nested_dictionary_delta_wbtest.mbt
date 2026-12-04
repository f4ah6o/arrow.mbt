///|
fn nested_delta_test_file() -> (@arrow.Schema, WireBytes) raise @arrow.ArrowError {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("list", nested_delta_test_kind()),
  ])
  let output = new_ipc_output()
  output.append(b"ARROW1\x00\x00"[:])
  output.write_schema_frame(schema, ReadLimits::default())
  (schema, output)
}

///|
test "nested File dictionary deltas use independent footer orders and validate the final index" {
  let (schema, output) = nested_delta_test_file()
  let final_values = delta_test_values([Some("a"), Some("初"), Some("")])
  // This physically early record references a dictionary value defined later.
  let first_record = output.nested_delta_test_record(final_values, b'\x02')
  let last_delta = output.test_dictionary_block(
    0L,
    delta_test_values([Some("")]),
    is_delta=true,
  )
  let second_record = output.nested_delta_test_record(final_values, b'\x01')
  let base = output.test_dictionary_block(0L, delta_test_values([Some("a")]))
  let first_delta = output.test_dictionary_block(
    0L,
    delta_test_values([Some("初")]),
    is_delta=true,
  )
  let input = output.finish_delta_test_file(
    schema,
    [base, first_delta, last_delta],
    [second_record, first_record],
  )
  // Both merges copy the normalized offsets and data twice: 2*(12+4+16+4).
  let limits = { ..ReadLimits::default(), max_body_bytes: 72 }
  let reader = FileReader::new(nested_file_buffer(input), limits~)
  let full = read_file(input, limits~)
  assert_eq(reader.num_batches(), 2)
  for index in [1, 0, 1] {
    let leaf = reader.get_batch(index).columns[0].children[0]
    assert_true(same_dictionary(leaf.dictionary.unwrap(), final_values))
    assert_eq(leaf.buffers[0].get(0), Some((index + 1).to_byte()))
    assert_eq(
      full.batches[index].columns[0].children[0].buffers[0].get(0),
      leaf.buffers[0].get(0),
    )
    assert_true(physical_equal(leaf.buffers[0].as_bytes_view().data(), input))
  }
  assert_true(
    (Ok(read_file(input, limits={ ..limits, max_body_bytes: 71 })) catch { error => Err(error) })
    is Err(LimitExceeded("IPC File dictionary delta copy limit")),
  )
  let invalid_index = (first_record.offset + first_record.metadata_size).to_int() + 8
  output.put(invalid_index, 2, 3L)
  let invalid = Bytes::from_array(output.bytes[:])
  let reader = FileReader::new(nested_file_buffer(invalid))
  assert_true(
    (Ok(reader.get_batch(1)) catch { error => Err(error) }) is Err(Invalid("dictionary index outside its values")),
  )
}

///|
test "nested File dictionary deltas reject missing or duplicate bases and repeated block offsets" {
  let (schema, output) = nested_delta_test_file()
  let values = delta_test_values([Some("a")])
  let base = output.test_dictionary_block(0L, values)
  let delta = output.test_dictionary_block(0L, values, is_delta=true)
  let input = output.finish_delta_test_file(schema, [delta, base], [])
  assert_true(
    (Ok(read_file(input)) catch { error => Err(error) }) is Err(Invalid("missing IPC dictionary base for delta")),
  )

  let (schema, output) = nested_delta_test_file()
  let base = output.test_dictionary_block(0L, values)
  let delta = output.test_dictionary_block(0L, values, is_delta=true)
  let duplicate = output.test_dictionary_block(0L, values)
  let input = output.finish_delta_test_file(schema, [base, delta, duplicate], [])
  assert_true(
    (Ok(read_file(input)) catch { error => Err(error) }) is Err(Invalid("IPC File contains replacement dictionaries")),
  )

  let (schema, output) = nested_delta_test_file()
  let base = output.test_dictionary_block(0L, values)
  let delta = output.test_dictionary_block(0L, values, is_delta=true)
  let input = output.finish_delta_test_file(schema, [base, delta, delta], [])
  assert_true(
    (Ok(read_file(input)) catch { error => Err(error) }) is Err(Invalid("unordered, overlapping, or unindexed IPC File block")),
  )
}

///|
test "nested File validates a delta field node even without any record referencing it" {
  let (schema, output) = nested_delta_test_file()
  let values = delta_test_values([Some("a")])
  let base = output.test_dictionary_block(0L, values)
  let delta = output.test_dictionary_block(0L, values, is_delta=true)
  let limits = ReadLimits::default()
  let view = nested_file_buffer(Bytes::from_array(output.bytes[:]))
  let frame = frame_at(view, delta.offset.to_int(), limits).unwrap()
  let nodes = frame.header.required_table(1).vector(1, 16, limits.max_fields)
  output.put(nodes.data.offset + nodes.position(0) + 8, 8, 2L)
  let input = output.finish_delta_test_file(schema, [base, delta], [])
  assert_true(
    (Ok(read_file(input)) catch { error => Err(error) }) is Err(Invalid("invalid IPC field node length or null count")),
  )
}
