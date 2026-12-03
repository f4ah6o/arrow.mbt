///|
fn zstd_error(size : Int64, payload : Bytes) -> @arrow.ArrowError raise {
  ignore(decompress_buffer(Zstd, wrapped_compressed_buffer(size, payload))) catch {
    error => return error
  }
  fail("expected a typed IPC ZSTD error")
}

///|
test "IPC ZSTD decodes concatenated ordinary frames with checksums" {
  let first = b"Hello, hello, hello, Arrow!"
  let second = Bytes::makei(300000, index => (index % 251).to_byte())
  let frames = @zstd.compress(first[:], checksum=true) +
    @zstd.compress(second[:], checksum=true)
  let expected = first + second
  let buffer = wrapped_compressed_buffer(expected.length().to_int64(), frames)
  assert_eq(decompress_buffer(Zstd, buffer).as_bytes_view(), expected[:])
}

///|
test "IPC ZSTD rejects truncated frames, corrupt magic, bad checksums and extra bytes" {
  let frame = @zstd.compress(b"ordinary data"[:], checksum=true)
  let length = frame.length()
  let truncated = frame[:length - 1].to_owned()
  let bad_checksum = frame[:length - 1].to_owned() +
    Bytes::makei(1, _ => (frame[length - 1].to_int() ^ 1).to_byte())
  for
    (size, payload) in [
      (13L, b""),
      (13L, b"garbage"),
      (13L, truncated),
      (13L, bad_checksum),
      (13L, frame + b"padding"),
      (26L, frame + truncated),
      (26L, frame + bad_checksum),
    ] {
    assert_true(zstd_error(size, payload) is Invalid(_))
  }
}

///|
test "IPC ZSTD requires the exact declared size, including zero" {
  let frame = @zstd.compress(b"data"[:])
  for size in [0L, 3L, 5L] {
    assert_true(zstd_error(size, frame) is Invalid(_))
  }
  let empty = @zstd.compress(b""[:], checksum=true)
  assert_eq(
    decompress_buffer(Zstd, wrapped_compressed_buffer(0L, empty)).length,
    0,
  )
}

///|
test "IPC ZSTD checks every frame window against the 128 MiB limit" {
  // Ordinary frames with a one-byte raw block and no content-size field.
  // Window descriptors 0x88 and 0x89 encode 128 MiB and 144 MiB.
  let at_limit = b"\x28\xb5\x2f\xfd\x00\x88\x09\x00\x00a"
  let over_limit = b"\x28\xb5\x2f\xfd\x00\x89\x09\x00\x00a"
  assert_eq(
    decompress_buffer(Zstd, wrapped_compressed_buffer(1L, at_limit)).as_bytes_view(),
    b"a"[:],
  )
  for (size, payload) in [(1L, over_limit), (2L, at_limit + over_limit)] {
    assert_true(
      zstd_error(size, payload) is LimitExceeded("IPC ZSTD window size"),
    )
  }
}

///|
test "IPC ZSTD consumes complete skippable frames and reports external dictionaries" {
  let frame = @zstd.compress(b"data"[:])
  let skip = @zstd.skippable_frame(0, b"metadata"[:])
  let buffer = wrapped_compressed_buffer(4L, skip + frame + skip)
  assert_eq(decompress_buffer(Zstd, buffer).as_bytes_view(), b"data"[:])
  let truncated_skip = skip[:skip.length() - 1].to_owned()
  assert_true(zstd_error(4L, frame + truncated_skip) is Invalid(_))

  // Single-segment frame, dictionary ID 1, one-byte raw final block.
  let with_dictionary_id = b"\x28\xb5\x2f\xfd\x21\x01\x01\x09\x00\x00a"
  assert_true(
    zstd_error(1L, with_dictionary_id)
    is Unsupported("IPC ZSTD external dictionary"),
  )
}
