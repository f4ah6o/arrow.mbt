///|
/// A least-significant-bit-first view over Arrow bitmap bytes.
pub struct Bitmap {
  priv bytes : BufferView
  bit_offset : Int64
  length : Int64
}

///|
pub fn Bitmap::new(
  bytes : BufferView,
  length : Int64,
  bit_offset~ : Int64 = 0L,
) -> Bitmap raise ArrowError {
  check_range(bit_offset, length, bytes.length.to_int64() * 8L)
  { bytes, bit_offset, length, }
}

///|
pub fn Bitmap::slice(
  self : Bitmap,
  offset : Int64,
  length : Int64,
) -> Bitmap raise ArrowError {
  check_range(offset, length, self.length)
  { bytes: self.bytes, bit_offset: self.bit_offset + offset, length, }
}

///|
pub fn Bitmap::get(self : Bitmap, index : Int64) -> Bool? {
  if index < 0L || index >= self.length {
    return None
  }
  let bit = self.bit_offset + index
  let byte = self.bytes.byte_at((bit / 8L).to_int()).to_int()
  Some((byte & (1 << (bit % 8L).to_int())) != 0)
}

///|
pub fn Bitmap::buffer(self : Bitmap) -> BufferView {
  self.bytes
}

///|
/// An absent bitmap represents an all-valid array without allocation.
pub struct ValidityBitmap {
  bitmap : Bitmap?
  length : Int64
}

///|
pub fn ValidityBitmap::all_valid(
  length : Int64,
) -> ValidityBitmap raise ArrowError {
  if length < 0L {
    raise Invalid("negative validity length")
  }
  { bitmap: None, length, }
}

///|
pub fn ValidityBitmap::from_bitmap(bitmap : Bitmap) -> ValidityBitmap {
  { bitmap: Some(bitmap), length: bitmap.length, }
}

///|
pub fn ValidityBitmap::slice(
  self : ValidityBitmap,
  offset : Int64,
  length : Int64,
) -> ValidityBitmap raise ArrowError {
  check_range(offset, length, self.length)
  match self.bitmap {
    Some(bitmap) => ValidityBitmap::from_bitmap(bitmap.slice(offset, length))
    None => { bitmap: None, length, }
  }
}

///|
pub fn ValidityBitmap::is_valid(self : ValidityBitmap, index : Int64) -> Bool? {
  if index < 0L || index >= self.length {
    return None
  }
  match self.bitmap {
    Some(bitmap) => bitmap.get(index)
    None => Some(true)
  }
}
