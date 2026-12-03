///|
/// Match the ZSTD reference decoder's default window cap of 128 MiB.
/// The decoder checks each frame header before growing its history.
const ZSTD_MAX_WINDOW_BITS = 27

///|
fn decode_zstd(
  source : BytesView,
  size : Int32,
) -> FixedArray[Byte] raise @arrow.ArrowError {
  let output = FixedArray::make(size, b'\x00')
  let decoder = @zstd.Decoder(
    max_window_bits=ZSTD_MAX_WINDOW_BITS,
    until=EndOfInput,
  )
  let status = decoder.step_into(source, output, end=true) catch {
    @codec.CodecError(LimitExceeded({ resource: Memory, .. }), _) =>
      raise @arrow.LimitExceeded("IPC ZSTD window size")
    @codec.CodecError(DictionaryRequired(_), _) =>
      raise @arrow.Unsupported("IPC ZSTD external dictionary")
    _ => raise @arrow.Invalid("invalid IPC ZSTD frame")
  }
  // Arrow accepts concatenated ZSTD frames. Validate the entire input,
  // including checksums and any following frames, without growing the output.
  if !(status is Done) || decoder.last_produced() != size {
    raise @arrow.Invalid("IPC ZSTD output size differs from its prefix")
  }
  if decoder.last_consumed() != source.length() {
    raise @arrow.Invalid("trailing bytes after IPC ZSTD frames")
  }
  output
}
