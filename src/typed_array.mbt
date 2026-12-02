///|
fn ArrayData::access_slot(
  self : ArrayData,
  index : Int64,
) -> Int64 raise ArrowError {
  if index < 0L || index >= self.length {
    raise Invalid("array index is out of bounds")
  }
  self.offset + index
}

///|
fn ArrayData::typed_slot(
  self : ArrayData,
  index : Int64,
) -> Int64? raise ArrowError {
  let slot = self.access_slot(index)
  if self.data_type is Null || !self.physical_valid(slot) {
    None
  } else {
    Some(slot)
  }
}

///|
fn ArrayData::fixed_bits(
  self : ArrayData,
  slot : Int64,
  width : Int32,
) -> Int64 {
  slot_bits(self.buffers[0], slot, width)
}

///|
/// A typed view over primitive storage. Only the selected slot is decoded.
pub struct PrimitiveArray[T] {
  data : ArrayData
  priv read : (ArrayData, Int64) -> T
}

///|
pub fn[T] PrimitiveArray::get(
  self : PrimitiveArray[T],
  index : Int64,
) -> T? raise ArrowError {
  self.data.typed_slot(index).map(slot => (self.read)(self.data, slot))
}

///|
pub fn[T] PrimitiveArray::slice(
  self : PrimitiveArray[T],
  offset : Int64,
  length : Int64,
) -> PrimitiveArray[T] raise ArrowError {
  { ..self, data: self.data.slice(offset, length), }
}

///|
pub fn PrimitiveArray::signed(
  data : ArrayData,
) -> PrimitiveArray[Int64] raise ArrowError {
  match data.data_type {
    Integer(kind) if kind.is_signed() => {
      let width = kind.width()
      {
        data,
        read: (array, slot) => signed_bits(array.fixed_bits(slot, width), width),
      }
    }
    _ => raise Invalid("expected a signed integer array")
  }
}

///|
pub fn PrimitiveArray::unsigned(
  data : ArrayData,
) -> PrimitiveArray[UInt64] raise ArrowError {
  match data.data_type {
    Integer(kind) if !kind.is_signed() => {
      let width = kind.width()
      {
        data,
        read: (array, slot) => {
          array.fixed_bits(slot, width).reinterpret_as_uint64()
        },
      }
    }
    _ => raise Invalid("expected an unsigned integer array")
  }
}

///|
pub fn PrimitiveArray::boolean(
  data : ArrayData,
) -> PrimitiveArray[Bool] raise ArrowError {
  guard data.data_type == Boolean else {
    raise Invalid("expected a Boolean array")
  }
  {
    data,
    read: (array, slot) => {
      let byte = array.buffers[0].byte_at((slot / 8L).to_int()).to_int()
      (byte & (1 << (slot % 8L).to_int())) != 0
    },
  }
}

///|
pub fn PrimitiveArray::float16_bits(
  data : ArrayData,
) -> PrimitiveArray[UInt16] raise ArrowError {
  guard data.data_type == FloatingPoint(Half) else {
    raise Invalid("expected a Float16 array")
  }
  {
    data,
    read: (array, slot) => array.fixed_bits(slot, 2).to_int().to_uint16(),
  }
}

///|
fn decode_float16(bits : Int32) -> Float {
  let sign = (bits & 0x8000) << 16
  let exponent = (bits >> 10) & 31
  let mut fraction = bits & 1023
  let mut single_exponent = exponent + 112
  if exponent == 31 {
    single_exponent = 255
  } else if exponent == 0 {
    if fraction == 0 {
      return Float::reinterpret_from_int(sign)
    }
    single_exponent = 113
    while fraction < 1024 {
      fraction = fraction << 1
      single_exponent -= 1
    }
    fraction = fraction & 1023
  }
  Float::reinterpret_from_int(sign | (single_exponent << 23) | (fraction << 13))
}

///|
pub fn PrimitiveArray::float16(
  data : ArrayData,
) -> PrimitiveArray[Float] raise ArrowError {
  guard data.data_type == FloatingPoint(Half) else {
    raise Invalid("expected a Float16 array")
  }
  {
    data,
    read: (array, slot) => decode_float16(array.fixed_bits(slot, 2).to_int()),
  }
}

///|
pub fn PrimitiveArray::float32(
  data : ArrayData,
) -> PrimitiveArray[Float] raise ArrowError {
  guard data.data_type == FloatingPoint(Single) else {
    raise Invalid("expected a Float32 array")
  }
  {
    data,
    read: (array, slot) => {
      Float::reinterpret_from_int(array.fixed_bits(slot, 4).to_int())
    },
  }
}

///|
pub fn PrimitiveArray::float64(
  data : ArrayData,
) -> PrimitiveArray[Double] raise ArrowError {
  guard data.data_type == FloatingPoint(Double) else {
    raise Invalid("expected a Float64 array")
  }
  {
    data,
    read: (array, slot) => array.fixed_bits(slot, 8).reinterpret_as_double(),
  }
}

///|
pub struct BinaryArray {
  data : ArrayData
}

///|
pub fn BinaryArray::new(data : ArrayData) -> BinaryArray raise ArrowError {
  match data.data_type {
    Binary
    | LargeBinary
    | BinaryView
    | FixedSizeBinary(_)
    | Utf8
    | LargeUtf8
    | Utf8View => { data, }
    _ => raise Invalid("expected a binary or UTF-8 array")
  }
}

///|
pub fn BinaryArray::slice(
  self : BinaryArray,
  offset : Int64,
  length : Int64,
) -> BinaryArray raise ArrowError {
  { data: self.data.slice(offset, length), }
}

///|
pub fn BinaryArray::get(
  self : BinaryArray,
  index : Int64,
) -> BufferView? raise ArrowError {
  guard self.data.typed_slot(index) is Some(slot) else { return None }
  let buffers = self.data.buffers
  let view = match self.data.data_type {
    FixedSizeBinary(width) =>
      buffers[0].slice((slot * width.to_int64()).to_int(), width)
    BinaryView | Utf8View => {
      let base = (slot * 16L).to_int()
      let length = buffers[0].read_le(base, 4).to_int()
      if length <= 12 {
        buffers[0].slice(base + 4, length)
      } else {
        let buffer = buffers[0].read_le(base + 8, 4).to_int() + 1
        let offset = buffers[0].read_le(base + 12, 4).to_int()
        buffers[buffer].slice(offset, length)
      }
    }
    _ => {
      let width = if self.data.data_type is (LargeBinary | LargeUtf8) {
        8
      } else {
        4
      }
      let start = slot_bits(buffers[0], slot, width).to_int()
      let end = slot_bits(buffers[0], slot + 1L, width).to_int()
      buffers[1].slice(start, end - start)
    }
  }
  Some(view)
}

///|
pub struct StringArray {
  data : ArrayData
}

///|
pub fn StringArray::new(data : ArrayData) -> StringArray raise ArrowError {
  match data.data_type {
    Utf8 | LargeUtf8 | Utf8View => { data, }
    _ => raise Invalid("expected a UTF-8 array")
  }
}

///|
pub fn StringArray::slice(
  self : StringArray,
  offset : Int64,
  length : Int64,
) -> StringArray raise ArrowError {
  { data: self.data.slice(offset, length), }
}

///|
pub fn StringArray::get(
  self : StringArray,
  index : Int64,
) -> String? raise ArrowError {
  let binary = BinaryArray::{ data: self.data, }
  guard binary.get(index) is Some(view) else { return None }
  let text = @utf8.decode(view.as_bytes_view()) catch {
    _ => raise Invalid("malformed UTF-8 string value")
  }
  Some(text)
}

///|
pub fn StringArray::validate(self : StringArray) -> Unit raise ArrowError {
  for index in 0L..<self.data.length {
    ignore(self.get(index))
  }
}

///|
#derive(Eq, Debug)
pub struct DecimalValue {
  unscaled : BigInt
  scale : Int32
}

///|
pub struct DecimalArray {
  data : ArrayData
  priv width : Int32
  priv limit : BigInt
  scale : Int32
}

///|
fn decimal_limit(precision : Int32) -> BigInt {
  BigInt::from_int(10).pow(BigInt::from_int(precision))
}

///|
pub fn DecimalArray::new(data : ArrayData) -> DecimalArray raise ArrowError {
  match data.data_type {
    Decimal(_, precision, scale) =>
      {
        data,
        width: fixed_width(data.data_type),
        limit: decimal_limit(precision),
        scale,
      }
    _ => raise Invalid("expected a decimal array")
  }
}

///|
pub fn DecimalArray::slice(
  self : DecimalArray,
  offset : Int64,
  length : Int64,
) -> DecimalArray raise ArrowError {
  { ..self, data: self.data.slice(offset, length), }
}

///|
pub fn DecimalArray::get(
  self : DecimalArray,
  index : Int64,
) -> DecimalValue? raise ArrowError {
  guard self.data.typed_slot(index) is Some(slot) else { return None }
  let buffer = self.data.buffers[0]
  let start = (slot * self.width.to_int64()).to_int()
  let high = buffer.byte_at(start + self.width - 1).to_int()
  let mut unscaled = BigInt::from_int(
    if high >= 128 {
      high - 256
    } else {
      high
    },
  )
  for i = self.width - 2; i >= 0; i = i - 1 {
    unscaled = unscaled
      .shl(8)
      .add(BigInt::from_int(buffer.byte_at(start + i).to_int()))
  }
  if unscaled.abs().compare(self.limit) >= 0 {
    raise Invalid("decimal value exceeds the declared precision")
  }
  Some({ unscaled, scale: self.scale, })
}

///|
pub fn DecimalArray::validate(self : DecimalArray) -> Unit raise ArrowError {
  for index in 0L..<self.data.length {
    ignore(self.get(index))
  }
}
