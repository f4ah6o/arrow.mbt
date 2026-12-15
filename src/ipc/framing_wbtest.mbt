///|
fn framing_test_message(
  body_length : Int64,
  with_custom_metadata : Bool,
) -> Bytes raise @arrow.ArrowError {
  let wire = WireBytes::new(4096)
  let root = wire.reserve(4)
  let message = wire.table([
    2,
    1,
    4,
    8,
    if with_custom_metadata {
      4
    } else {
      0
    },
  ])
  wire.link(root, message.pos)
  wire.put(message.slots[0], 2, 4L) // MetadataVersion::V5
  wire.put(message.slots[1], 1, 1L) // MessageHeader::Schema
  let schema_table = wire.table([])
  wire.link(message.slots[2], schema_table.pos)
  wire.put(message.slots[3], 8, body_length)
  if with_custom_metadata {
    let kv = wire.table([])
    let vec = wire.vector(1, 4, 4)
    wire.link(vec + 4, kv.pos)
    wire.link(message.slots[4], vec)
  }
  wire.align(8)
  let meta_len = wire.bytes.length()
  let out = WireBytes::new(4096)
  out.number(4, -1L)
  out.number(4, meta_len.to_int64())
  out.append_wire(wire)
  if body_length > 0L {
    ignore(out.reserve(body_length.to_int()))
  }
  Bytes::from_array(out.bytes[:])
}

///|
test "IPC framing handles EOF without EOS and rejects trailing bytes after EOS" {
  let schema = @arrow.Schema::new([])
  let stream = write_stream(schema, [])
  // Strip the trailing 8-byte EOS marker (0xFFFFFFFF 0x00000000).
  let without_eos = stream[:stream.length() - 8].to_owned()
  let decoded = read_stream(without_eos)
  assert_true(decoded.schema == schema)
  assert_eq(decoded.batches.length(), 0)

  let trailing = stream + b"\x00"
  let result : Result[IpcData, @arrow.ArrowError] = Ok(read_stream(trailing)) catch {
    err => Err(err)
  }
  assert_true(result is Err(Invalid("bytes following IPC EOS")))
}

///|
test "IPC framing rejects truncated metadata before checking max_metadata_bytes" {
  // 8-byte continuation prefix declaring 10 metadata bytes, with only 4 bytes left.
  let truncated = b"\xff\xff\xff\xff\x0a\x00\x00\x00\x00\x00\x00\x00"
  let limits = { ..ReadLimits::default(), max_metadata_bytes: 6, }
  let result : Result[Frame?, @arrow.ArrowError] = Ok(
    frame_at(@arrow.Buffer::new(truncated).view(), 0, limits),
  ) catch {
    err => Err(err)
  }
  assert_true(result is Err(Invalid(_)))
}

///|
test "IPC framing rejects schema messages with a body and message custom metadata" {
  let schema_with_body = framing_test_message(8L, false)
  let body_result : Result[Frame?, @arrow.ArrowError] = Ok(
    frame_at(
      @arrow.Buffer::new(schema_with_body).view(),
      0,
      ReadLimits::default(),
    ),
  ) catch {
    err => Err(err)
  }
  assert_true(body_result is Err(Invalid("IPC schema message has a body")))

  let with_custom_meta = framing_test_message(0L, true)
  let meta_result : Result[Frame?, @arrow.ArrowError] = Ok(
    frame_at(
      @arrow.Buffer::new(with_custom_meta).view(),
      0,
      ReadLimits::default(),
    ),
  ) catch {
    err => Err(err)
  }
  assert_true(meta_result is Err(Unsupported("IPC message custom metadata")))
}

///|
test "IPC framing returns None at exact EOF" {
  let empty = @arrow.Buffer::new(b"").view()
  assert_true(frame_at(empty, 0, ReadLimits::default()) is None)
}
