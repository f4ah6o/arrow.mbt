///|
fn nested_delta_test_kind() -> @arrow.DataType raise @arrow.ArrowError {
  List(@arrow.Field::new("item", Dictionary(Int16, Utf8, false)))
}

///|
fn nested_delta_test_stream() -> WireBytes raise @arrow.ArrowError {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("list", nested_delta_test_kind()),
  ])
  let output = new_ipc_output()
  output.write_schema_frame(schema, ReadLimits::default())
  output
}

///|
fn WireBytes::nested_delta_test_record(
  self : WireBytes,
  values : @arrow.ArrayData,
  index : Byte,
) -> WrittenBlock raise @arrow.ArrowError {
  let child = @arrow.ArrayData::new(
    Dictionary(Int16, Utf8, false),
    1L,
    buffers=[@arrow.Buffer::new(Bytes::from_array([index, b'\x00'])).view()],
    dictionary=values,
  )
  let list = @arrow.ArrayData::new(
    nested_delta_test_kind(),
    1L,
    buffers=[@arrow.Buffer::new(b"\x00\x00\x00\x00\x01\x00\x00\x00").view()],
    children=[child],
  )
  self.write_batch_frame([list], 1L, ReadLimits::default())
}

///|
test "nested stream dictionary deltas reuse exact frame and cumulative limits" {
  let output = nested_delta_test_stream()
  let base = delta_test_values([Some("abcdefgh")])
  let two = delta_test_values([Some("abcdefgh"), Some("ijklmnop")])
  let three = delta_test_values([
    Some("abcdefgh"),
    Some("ijklmnop"),
    Some("qrstuvwx"),
  ])
  output.delta_test_full(0L, base)
  ignore(output.nested_delta_test_record(base, b'\x00'))
  output.delta_test_frame(0L, delta_test_values([Some("ijklmnop")]))
  ignore(output.nested_delta_test_record(two, b'\x01'))
  output.delta_test_frame(0L, delta_test_values([Some("qrstuvwx")]))
  ignore(output.nested_delta_test_record(three, b'\x02'))
  output.write_eos()
  let input = Bytes::from_array(output.bytes[:])
  // The two merges cost 2 * (12 offsets + 16 data) and 2 * (16 + 24).
  let limits = {
    ..ReadLimits::default(),
    max_rows: 3L,
    max_values_per_batch: 3L,
    max_body_bytes: 136,
    max_messages: 7,
  }
  let reader = StreamReader::new(@arrow.Buffer::new(input).view(), limits~)
  let batches = [
    reader.next().unwrap(),
    reader.next().unwrap(),
    reader.next().unwrap(),
  ]
  assert_true(reader.next() is None)
  assert_eq(reader.dictionary_copy_bytes_left, 0L)
  let snapshots = [base, two, three]
  for i, batch in batches {
    let leaf = batch.columns[0].children[0]
    assert_true(same_dictionary(leaf.dictionary.unwrap(), snapshots[i]))
    assert_eq(leaf.buffers[0].get(0), Some(i.to_byte()))
  }
  for
    (limited, reason) in [
      ({ ..limits, max_rows: 2L, }, "IPC dictionary delta row or value limit"),
      (
        { ..limits, max_values_per_batch: 2L, },
        "IPC dictionary delta row or value limit",
      ),
      ({ ..limits, max_body_bytes: 15, }, "IPC body size"),
      (
        { ..limits, max_body_bytes: 27, },
        "IPC dictionary delta normalized byte limit",
      ),
      (
        { ..limits, max_body_bytes: 135, },
        "IPC stream dictionary delta copy limit",
      ),
      ({ ..limits, max_messages: 6, }, "IPC message limit"),
    ] {
    let result = Ok(read_stream(input, limits=limited)) catch {
      error => Err(error)
    }
    assert_true(result is Err(LimitExceeded(actual)) && actual == reason)
  }
}

///|
test "nested stream dictionary deltas require a base and validate frames and indices" {
  let one = delta_test_values([Some("a")])
  let two = delta_test_values([Some("a"), Some("a")])
  let missing = nested_delta_test_stream()
  missing.delta_test_frame(0L, one)
  let result = Ok(read_stream(Bytes::from_array(missing.bytes[:]))) catch {
    error => Err(error)
  }
  assert_true(result is Err(Invalid("missing IPC dictionary base for delta")))

  let output = nested_delta_test_stream()
  output.delta_test_full(0L, one)
  let delta_start = output.bytes.length()
  output.delta_test_frame(0L, one)
  let delta_end = output.bytes.length()
  let result = Ok(read_stream(Bytes::from_array(output.bytes[:delta_end - 1]))) catch {
    error => Err(error)
  }
  assert_true(result is Err(Invalid("IPC range outside the containing buffer")))

  let block = output.nested_delta_test_record(two, b'\x01')
  let body = (block.offset + block.metadata_size).to_int()
  // List offsets occupy the first eight body bytes; the leaf indices follow.
  for index in [2L, -1L] {
    output.put(body + 8, 2, index)
    let result = Ok(read_stream(Bytes::from_array(output.bytes[:]))) catch {
      error => Err(error)
    }
    assert_true(result is Err(Invalid("dictionary index outside its values")))
  }

  let limits = ReadLimits::default()
  let input = @arrow.Buffer::new(Bytes::from_array(output.bytes[:delta_end])).view()
  let frame = frame_at(input, delta_start, limits).unwrap()
  let nodes = frame.header.required_table(1).vector(1, 16, limits.max_fields)
  output.put(nodes.data.offset + nodes.position(0) + 8, 8, 2L)
  let result = Ok(read_stream(Bytes::from_array(output.bytes[:delta_end]))) catch {
    error => Err(error)
  }
  assert_true(
    result is Err(Invalid("invalid IPC field node length or null count")),
  )
}
