///|
fn batch_buffer(
  body : @arrow.BufferView,
  buffers : Vector,
  index : Int32,
) -> @arrow.BufferView raise @arrow.ArrowError {
  let pos = buffers.position(index)
  let data = buffers.data
  let offset = bounded(signed(data, pos, 8), body.length)
  let length = bounded(signed(data, pos + 8, 8), body.length - offset)
  body.slice(offset, length)
}

///|
fn compression_prefix(
  encoded : @arrow.BufferView,
) -> Int64 raise @arrow.ArrowError {
  if encoded.length < 8 {
    raise @arrow.Invalid("truncated IPC compressed buffer length")
  }
  let declared = signed(encoded, 0, 8)
  if declared < -1L {
    raise @arrow.Invalid("negative IPC compressed buffer length")
  }
  declared
}

///|
fn check_lz4_body(
  body : @arrow.BufferView,
  buffers : Vector,
  limit : Int32,
) -> Unit raise @arrow.ArrowError {
  // Preflight the whole compressed body before the first output allocation.
  // Use subtraction instead of adding untrusted 64-bit length prefixes.
  let mut remaining = limit.to_int64()
  for i in 0..<buffers.count {
    let encoded = batch_buffer(body, buffers, i)
    if encoded.length == 0 {
      continue
    }
    let declared = compression_prefix(encoded)
    let length = if declared == -1L {
      (encoded.length - 8).to_int64()
    } else {
      declared
    }
    if length > remaining {
      raise @arrow.LimitExceeded("IPC decompressed body size")
    }
    remaining -= length
  }
}

///|
fn lz4_buffer(
  encoded : @arrow.BufferView,
) -> @arrow.BufferView raise @arrow.ArrowError {
  if encoded.length == 0 {
    return encoded
  }
  let declared = compression_prefix(encoded)
  let input = encoded.slice(8, encoded.length - 8)
  if declared == -1L {
    // This buffer was not compressed. Keep its original shared backing.
    return input
  }
  let source = input.as_bytes_view()
  if source.length() < 4 || source[:4] != b"\x04\x22\x4d\x18"[:] {
    raise @arrow.Invalid("invalid IPC LZ4 frame magic")
  }

  // The caller finished check_lz4_body, so this fits max_body_bytes and Int32.
  let output = FixedArray::make(declared.to_int(), b'\x00')
  let decoder = @lz4.Decoder(until=EndOfMember)
  let status = decoder.step(source, output.mut_view(), end=true) catch {
    _ => raise @arrow.Invalid("invalid IPC LZ4 frame")
  }
  // One complete frame per buffer. NeedMoreOutput is a size mismatch, never
  // an instruction to grow the declared output. Also reject trailing members.
  if !(status is Done) || decoder.last_produced() != output.length() {
    raise @arrow.Invalid("IPC LZ4 output size differs from its prefix")
  }
  if decoder.last_consumed() != source.length() {
    raise @arrow.Invalid("trailing bytes after IPC LZ4 frame")
  }
  @arrow.Buffer::new(Bytes::from_array(output[:])).view()
}
