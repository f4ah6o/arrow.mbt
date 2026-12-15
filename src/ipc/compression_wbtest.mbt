///|
fn wrapped_compressed_buffer(
  size : Int64,
  payload : Bytes,
) -> @arrow.BufferView {
  let bytes = Bytes::makei(8 + payload.length(), index => {
    if index < 8 {
      (size >> (index * 8)).to_byte()
    } else {
      payload[index - 8]
    }
  })
  @arrow.Buffer::new(bytes).view()
}

///|
fn expect_invalid_lz4(encoded : @arrow.BufferView) -> Unit raise {
  assert_true(
    try {
      ignore(decompress_buffer(Lz4Frame, encoded))
      false
    } catch {
      Invalid(_) => true
      _ => false
    },
  )
}

///|
test "IPC compressed bodies borrow empty and uncompressed buffers" {
  for codec in [Lz4Frame, Zstd] {
    let empty = @arrow.Buffer::new(b"storage").view().slice(4, 0)
    let kept_empty = decompress_buffer(codec, empty)
    assert_eq(kept_empty.offset, 4)
    assert_true(
      physical_equal(
        empty.as_bytes_view().data(),
        kept_empty.as_bytes_view().data(),
      ),
    )
    let input = wrapped_compressed_buffer(-1L, b"raw")
    let output = decompress_buffer(codec, input)
    assert_eq(output.offset, input.offset + 8)
    assert_true(
      physical_equal(
        input.as_bytes_view().data(),
        output.as_bytes_view().data(),
      ),
    )
    assert_eq(output.as_bytes_view(), b"raw"[:])
    let input = wrapped_compressed_buffer(-1L, b"")
    let output = decompress_buffer(codec, input)
    assert_eq(output.length, 0)
    assert_eq(output.offset, input.offset + 8)
  }
}

///|
test "IPC LZ4 decodes exactly one frame to the declared length" {
  let bytes = b"Hello, hello, hello, Arrow!"
  let frame = @lz4.compress(bytes[:], block_checksum=true)
  let size = bytes.length().to_int64()
  assert_eq(
    decompress_buffer(Lz4Frame, wrapped_compressed_buffer(size, frame)).as_bytes_view(),
    bytes[:],
  )
  expect_invalid_lz4(wrapped_compressed_buffer(size - 1L, frame))
  expect_invalid_lz4(wrapped_compressed_buffer(size + 1L, frame))
  expect_invalid_lz4(wrapped_compressed_buffer(size, frame + frame))
  expect_invalid_lz4(wrapped_compressed_buffer(size, frame + b"padding"))
  let empty = @lz4.compress(b""[:])
  assert_eq(
    decompress_buffer(Lz4Frame, wrapped_compressed_buffer(0L, empty)).length,
    0,
  )
}

///|
test "IPC LZ4 handles several blocks beyond the decoder window" {
  let bytes = Bytes::makei(300000, index => (index % 251).to_byte())
  for linked in [true, false] {
    let frame = @lz4.compress(bytes[:], linked~, block_checksum=true)
    let output = decompress_buffer(
      Lz4Frame,
      wrapped_compressed_buffer(bytes.length().to_int64(), frame),
    )
    assert_eq(output.as_bytes_view(), bytes[:])
  }
}

///|
test "IPC LZ4 rejects invalid prefixes, wrong framing and bad checksums" {
  expect_invalid_lz4(@arrow.Buffer::new(b"short").view())
  expect_invalid_lz4(wrapped_compressed_buffer(-2L, b"raw"))
  expect_invalid_lz4(wrapped_compressed_buffer(0L, b""))
  expect_invalid_lz4(
    wrapped_compressed_buffer(0L, @lz4.skippable_frame(0, b""[:])),
  )
  let frame = @lz4.compress(b"ordinary data"[:], checksum=true)
  let length = frame.length()
  expect_invalid_lz4(
    wrapped_compressed_buffer(13L, frame[:length - 1].to_owned()),
  )
  let bad_checksum = Bytes::makei(length, i => {
    if i == length - 1 {
      (frame[i].to_int() ^ 1).to_byte()
    } else {
      frame[i]
    }
  })
  expect_invalid_lz4(wrapped_compressed_buffer(13L, bad_checksum))
}

///|
fn compressed_wire_buffers(offset : Int32, length : Int32) -> Vector {
  // Two little-endian Arrow Buffer structs: (0, offset), (offset, length).
  {
    data: @arrow.Buffer::new(
      Bytes::makei(32, i => {
        let value = if i < 8 {
          0L
        } else if i < 24 {
          offset.to_int64()
        } else {
          length.to_int64()
        }
        (value >> (8 * (i % 8))).to_byte()
      }),
    ).view(),
    start: 0,
    count: 2,
    width: 16,
  }
}

///|
test "IPC compressed bodies budget every buffer before decompressing" {
  let first = wrapped_compressed_buffer(44L, b"frame bytes")
  let second = wrapped_compressed_buffer(-1L, b"raw bytes")
  let buffers = compressed_wire_buffers(first.length, second.length)
  let body = @arrow.Buffer::new(
    first.as_bytes_view().to_owned() + second.as_bytes_view().to_owned(),
  ).view()
  // The stored body fits both budgets. Its declared output only fits 53.
  assert_true(body.length <= 52)
  check_compressed_body(body, buffers, 53)
  assert_true(
    try {
      check_compressed_body(body, buffers, 52)
      false
    } catch {
      LimitExceeded("IPC decompressed body size") => true
      _ => false
    },
  )
  let oversized = wrapped_compressed_buffer(0x7fffffffffffffffL, b"")
  let empty = wrapped_compressed_buffer(-1L, b"")
  let buffers = compressed_wire_buffers(oversized.length, empty.length)
  let body = @arrow.Buffer::new(
    oversized.as_bytes_view().to_owned() + empty.as_bytes_view().to_owned(),
  ).view()
  assert_true(
    try {
      check_compressed_body(body, buffers, 256)
      false
    } catch {
      LimitExceeded("IPC decompressed body size") => true
      _ => false
    },
  )
}

///|
test "IPC compression rejects unsupported method, short buffers and negative prefixes" {
  // Build a RecordBatch table with BodyCompression(codec=0, method=1).
  let wire = WireBytes::new(256)
  let root = wire.reserve(4)
  let batch = wire.table([0, 0, 0, 4])
  wire.link(root, batch.pos)
  let compression = wire.table([1, 1])
  wire.put(compression.slots[0], 1, 0L) // LZ4_FRAME
  wire.put(compression.slots[1], 1, 1L) // unsupported BodyCompressionMethod
  wire.link(batch.slots[3], compression.pos)
  let batch_table = Table::root(
    @arrow.Buffer::new(Bytes::from_array(wire.bytes[:])).view(),
  )
  let method_result : Result[CompressionCodec?, @arrow.ArrowError] = Ok(
    batch_compression(batch_table),
  ) catch {
    err => Err(err)
  }
  assert_true(method_result is Err(Unsupported("IPC compressed body")))

  // Verify exact error messages for truncated and negative declared lengths.
  let short_result : Result[@arrow.BufferView, @arrow.ArrowError] = Ok(
    decompress_buffer(Lz4Frame, @arrow.Buffer::new(b"short").view()),
  ) catch {
    err => Err(err)
  }
  assert_true(
    short_result is Err(Invalid("truncated IPC compressed buffer length")),
  )

  let neg_buf = wrapped_compressed_buffer(-2L, b"raw")
  let neg_result : Result[@arrow.BufferView, @arrow.ArrowError] = Ok(
    decompress_buffer(Lz4Frame, neg_buf),
  ) catch {
    err => Err(err)
  }
  assert_true(
    neg_result is Err(Invalid("negative IPC compressed buffer length")),
  )

  // Ensure negative declared lengths are rejected during preflight budgeting
  // rather than inflating remaining budget.
  let empty = wrapped_compressed_buffer(-1L, b"")
  let buffers = compressed_wire_buffers(neg_buf.length, empty.length)
  let body = @arrow.Buffer::new(
    neg_buf.as_bytes_view().to_owned() + empty.as_bytes_view().to_owned(),
  ).view()
  let budget_result : Result[Unit, @arrow.ArrowError] = Ok(
    check_compressed_body(body, buffers, 64),
  ) catch {
    err => Err(err)
  }
  assert_true(
    budget_result is Err(Invalid("negative IPC compressed buffer length")),
  )
}
