///|
fn WireBytes::set_int64_delta_fields(
  self : WireBytes,
  fields : Vector,
) -> Unit raise @arrow.ArrowError {
  // Use the low-level metadata helpers to build Reader input.
  for index in 0..<fields.count {
    let field = fields.table(index)
    let kind = self.write_type(Integer(Int64))
    self.put(field.slot(2, 1).unwrap(), 1, 2L)
    self.link(field.slot(3, 4).unwrap(), kind.pos)
  }
}

///|
fn WireBytes::int64_delta_schema_frame(
  self : WireBytes,
  schema : @arrow.Schema,
  limits : ReadLimits,
) -> Unit raise @arrow.ArrowError {
  let metadata = WireBytes::new(limits.max_metadata_bytes)
  let message = metadata.write_message(1L, 0L)
  let schema_pos = metadata.write_schema(schema, limits)
  metadata.link(message.slots[2], schema_pos)
  let view = @arrow.Buffer::new(Bytes::from_array(metadata.bytes[:])).view()
  metadata.set_int64_delta_fields(
    Table::new(view, schema_pos).vector(1, 4, limits.max_fields),
  )
  self.write_frame(metadata)
}

///|
fn WireBytes::finish_int64_delta_file(
  self : WireBytes,
  schema : @arrow.Schema,
  dictionaries : Array[WrittenBlock],
  limits : ReadLimits,
) -> Bytes raise @arrow.ArrowError {
  self.write_eos()
  let footer = WireBytes::new(limits.max_metadata_bytes)
  footer.write_footer(schema, { dictionaries, records: [], }, [], limits)
  let view = @arrow.Buffer::new(Bytes::from_array(footer.bytes[:])).view()
  let schema_table = Table::root(view).required_table(1)
  footer.set_int64_delta_fields(schema_table.vector(1, 4, limits.max_fields))
  self.append_wire(footer)
  self.number(4, footer.bytes.length().to_int64())
  self.append(b"ARROW1"[:])
  Bytes::from_array(self.bytes[:])
}

///|
fn int64_delta_values(
  slots : ArrayView[Int64],
  validity? : Bytes,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let data = @buffer.Buffer()
  for value in slots {
    data.write_int64_le(value)
  }
  let length = slots.length().to_int64()
  let validity = validity.map(bytes => {
    @arrow.Bitmap::new(@arrow.Buffer::new(bytes).view(), length)
  })
  @arrow.ArrayData::new(
    Integer(Int64),
    length,
    buffers=[@arrow.Buffer::new(data.to_bytes()).view()],
    validity?,
  )
}

///|
fn WireBytes::int64_delta_record(
  self : WireBytes,
  indices : Bytes,
) -> Unit raise @arrow.ArrowError {
  // Dictionary records store only the index array on the wire.
  let column = @arrow.ArrayData::new(
    Integer(Int8),
    indices.length().to_int64(),
    buffers=[@arrow.Buffer::new(indices).view()],
  )
  ignore(self.write_batch_frame([column], column.length, ReadLimits::default()))
}

///|
test "Int64 Stream delta copies exact slots and retains immutable snapshots" {
  let limits = { ..ReadLimits::default(), max_body_bytes: 148, }
  let output = new_ipc_output()
  output.int64_delta_schema_frame(delta_test_schema(), limits)
  let min = -9223372036854775808L
  let max = 9223372036854775807L
  let wide = 9007199254740993L
  let base = int64_delta_values([min, 73L], validity=b"\x01")
  let delta = int64_delta_values(
    [max, wide, 7L, 8L, 9L, 10L, -wide],
    validity=b"\x3f",
  )
  let expected = int64_delta_values(
    [min, 73L, max, wide, 7L, 8L, 9L, 10L, -wide],
    validity=b"\xfd\x00",
  )
  output.delta_test_full(0L, base)
  output.int64_delta_record(b"\x00\x01")
  output.delta_test_frame(0L, delta)
  output.int64_delta_record(b"\x01\x02\x03\x08")
  let empty = output.test_dictionary_block(
    0L,
    int64_delta_values([]),
    is_delta=true,
  )
  output.int64_delta_record(b"\x03")
  output.write_eos()

  let input = Bytes::from_array(output.bytes[:])
  let view = @arrow.Buffer::new(input).view()
  let reader = StreamReader::new(view, limits~)
  let first = reader.next().unwrap().columns[0].dictionary.unwrap()
  let second = reader.next().unwrap().columns[0]
  let merged = second.dictionary.unwrap()
  let third = reader.next().unwrap().columns[0].dictionary.unwrap()
  assert_true(reader.next() is None)
  assert_eq(reader.dictionary_copy_bytes_left, 0L) // 2 * (9 * 8 + 2)
  assert_eq(first.length, 2L)
  assert_true(physical_equal(first.buffers[0].as_bytes_view().data(), input))
  assert_true(physical_equal(second.buffers[0].as_bytes_view().data(), input))
  assert_false(physical_equal(merged.buffers[0].as_bytes_view().data(), input))
  assert_true(
    physical_equal(
      merged.buffers[0].as_bytes_view().data(),
      third.buffers[0].as_bytes_view().data(),
    ),
  )
  assert_eq(merged.offset, 0L)
  assert_eq(
    merged.buffers[0].as_bytes_view(),
    expected.buffers[0].as_bytes_view(),
  )
  assert_eq(merged.validity.unwrap().buffer().as_bytes_view(), b"\xfd\x00"[:])
  assert_false(second.is_physically_null(0L))
  assert_true(second.is_logically_null(0L))
  assert_true(second.is_logically_null(3L))

  let frame = frame_at(view, empty.offset.to_int(), limits).unwrap()
  let nodes = frame.header.required_table(1).vector(1, 16, 1)
  output.put(nodes.data.offset + nodes.position(0) + 8, 8, 1L)
  let result = Ok(read_stream(Bytes::from_array(output.bytes[:]), limits~)) catch {
    error => Err(error)
  }
  assert_true(
    result is Err(Invalid("invalid IPC field node length or null count")),
  )
}

///|
test "Int64 Reader delta limits count normalized bytes across dictionary IDs" {
  let schema = delta_test_schema(fields=2)
  let limits = { ..ReadLimits::default(), max_body_bytes: 66, }
  // A redundant all-valid bitmap must not add to the normalized size.
  let valid = int64_delta_values([1L], validity=b"\xff")
  let (merged, copied) = merge_int64_dictionary(valid, valid, 16L, 32L, "")
  assert_true(merged.validity is None)
  assert_eq(copied, 32L)
  let null = int64_delta_values([2L], validity=b"\x00")
  for file in [false, true] {
    let output = new_ipc_output()
    if file {
      output.append(b"ARROW1\x00\x00"[:])
    }
    output.int64_delta_schema_frame(schema, limits)
    let dictionaries = [
      output.test_dictionary_block(0L, valid),
      output.test_dictionary_block(1L, valid),
      output.test_dictionary_block(0L, null, is_delta=true),
      output.test_dictionary_block(1L, valid, is_delta=true),
    ]
    let input = if file {
      output.finish_int64_delta_file(schema, dictionaries, limits)
    } else {
      output.write_eos()
      Bytes::from_array(output.bytes[:])
    }
    let read = fn(limits : ReadLimits) -> IpcData raise @arrow.ArrowError {
      if file {
        read_file(input, limits~)
      } else {
        read_stream(input, limits~)
      }
    }
    ignore(read(limits)) // 2 * (8 * 2 + 1) + 2 * (8 * 2)
    let copy_error = if file {
      "IPC File dictionary delta copy limit"
    } else {
      "IPC stream dictionary delta copy limit"
    }
    for
      (limited, reason) in [
        (
          { ..limits, max_body_bytes: 16, },
          "IPC dictionary delta normalized byte limit",
        ),
        ({ ..limits, max_body_bytes: 65, }, copy_error),
        ({ ..limits, max_rows: 1L, }, "IPC dictionary delta row or value limit"),
        (
          { ..limits, max_values_per_batch: 1L, },
          "IPC dictionary delta row or value limit",
        ),
      ] {
      let result = Ok(read(limited)) catch { error => Err(error) }
      assert_true(result is Err(LimitExceeded(actual)) && actual == reason)
    }
  }
}
