///|
priv enum CompressionCodec {
  Lz4Frame
  Zstd
}

///|
fn batch_compression(
  batch : Table,
) -> CompressionCodec? raise @arrow.ArrowError {
  guard batch.sub(3) is Some(compression) else { return None }
  // LZ4_FRAME and BUFFER both default to zero in the FlatBuffer schema.
  if compression.number(1, 1, 0L) != 0L {
    raise @arrow.Unsupported("IPC compressed body")
  }
  match compression.number(0, 1, 0L) {
    0L => Some(Lz4Frame)
    1L => Some(Zstd)
    _ => raise @arrow.Unsupported("IPC compressed body")
  }
}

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
fn check_compressed_body(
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
fn decompress_buffer(
  codec : CompressionCodec,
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
  // The caller finished check_compressed_body, so the length fits Int32.
  let size = declared.to_int()
  let output = match codec {
    Lz4Frame => decode_lz4(source, size)
    Zstd => decode_zstd(source, size)
  }
  @arrow.Buffer::new(Bytes::from_array(output[:])).view()
}

///|
fn decode_lz4(
  source : BytesView,
  size : Int32,
) -> FixedArray[Byte] raise @arrow.ArrowError {
  if source.length() < 4 || source[:4] != b"\x04\x22\x4d\x18"[:] {
    raise @arrow.Invalid("invalid IPC LZ4 frame magic")
  }

  let output = FixedArray::make(size, b'\x00')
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
  output
}
