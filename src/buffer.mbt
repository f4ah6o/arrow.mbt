///|
/// Error classes shared by the memory model and its consumers.
#derive(Debug)
pub(all) suberror ArrowError {
  Invalid(String)
  Unsupported(String)
  LimitExceeded(String)
}

///|
fn checked_end(offset : Int64, length : Int64) -> Int64 raise ArrowError {
  if offset < 0L || length < 0L {
    raise Invalid("negative offset or length")
  }
  if length > @int64.MAX_VALUE - offset {
    raise LimitExceeded("offset plus length exceeds Int64")
  }
  offset + length
}

///|
fn check_range(
  offset : Int64,
  length : Int64,
  limit : Int64,
) -> Unit raise ArrowError {
  if checked_end(offset, length) > limit {
    raise Invalid("range exceeds its backing storage")
  }
}

///|
/// Shared immutable bytes. Constructing a buffer takes an existing Bytes value
/// without copying it.
pub struct Buffer {
  priv data : Bytes
}

///|
pub fn Buffer::new(data : Bytes) -> Buffer {
  { data, }
}

///|
pub fn Buffer::length(self : Buffer) -> Int32 {
  self.data.length()
}

///|
pub fn Buffer::view(self : Buffer) -> BufferView {
  { buffer: self, offset: 0, length: self.length(), }
}

///|
/// A byte range backed by a shared Buffer.
pub struct BufferView {
  priv buffer : Buffer
  offset : Int32
  length : Int32
}

///|
pub fn BufferView::slice(
  self : BufferView,
  offset : Int32,
  length : Int32,
) -> BufferView raise ArrowError {
  check_range(offset.to_int64(), length.to_int64(), self.length.to_int64())
  // The checked range is within self, which is already within the backing Bytes.
  { buffer: self.buffer, offset: self.offset + offset, length, }
}

///|
pub fn BufferView::get(self : BufferView, index : Int32) -> Byte? {
  if index < 0 || index >= self.length {
    None
  } else {
    Some(self.byte_at(index))
  }
}

///|
fn BufferView::byte_at(self : BufferView, index : Int32) -> Byte {
  self.buffer.data[self.offset + index]
}

///|
pub fn BufferView::as_bytes_view(self : BufferView) -> BytesView {
  self.buffer.data.exact_view(start=self.offset, end=self.offset + self.length)
}

///|
/// The bytes at an already checked fixed-width slot, interpreted as little endian.
fn BufferView::read_le(
  self : BufferView,
  byte_offset : Int32,
  width : Int32,
) -> Int64 {
  let mut bits = 0L
  for i in 0..<width {
    bits = bits | (self.byte_at(byte_offset + i).to_int().to_int64() << (i * 8))
  }
  bits
}
