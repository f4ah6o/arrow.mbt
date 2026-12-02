///|
/// A single value for ArrayBuilder. None, supplied to append, denotes NULL.
pub(all) enum Scalar {
  Boolean(Bool)
  Signed(Int64)
  Unsigned(UInt64)
  Float16Bits(UInt16)
  Float32(Float)
  Float64(Double)
  ByteString(Bytes)
  Text(String)
  Decimal(BigInt)
  Temporal(TemporalValue)
}

///|
priv enum BuilderLayout {
  NullSlots
  BitSlots
  FixedSlots(Int32)
  OffsetSlots(Int32)
  ViewSlots
}

///|
/// Accumulates Arrow physical buffers directly. finish snapshots the buffers
/// so subsequent appends cannot modify an existing array.
pub struct ArrayBuilder {
  data_type : DataType
  priv layout : BuilderLayout
  priv data : Array[Byte]
  priv aux : Array[Byte]
  priv validity : Array[Byte]
  priv decimal_bound : BigInt?
  priv mut length : Int32
  priv mut has_null : Bool
}

///|
pub fn ArrayBuilder::new(data_type : DataType) -> ArrayBuilder raise ArrowError {
  data_type.validate()
  let layout = match data_type {
    Null => NullSlots
    Boolean => BitSlots
    Binary | Utf8 => OffsetSlots(4)
    LargeBinary | LargeUtf8 => OffsetSlots(8)
    BinaryView | Utf8View => ViewSlots
    Integer(_)
    | FloatingPoint(_)
    | Decimal(_, _, _)
    | FixedSizeBinary(_)
    | Date32
    | Date64
    | Time32(_)
    | Time64(_)
    | Timestamp(_, _)
    | Duration(_)
    | Interval(_) => FixedSlots(fixed_width(data_type))
    _ =>
      raise Unsupported(
        "nested arrays are assembled from child arrays with ArrayData::new",
      )
  }
  let data = []
  if layout is OffsetSlots(width) {
    append_bits(data, 0L, width)
  }
  let decimal_bound = match data_type {
    Decimal(_, precision, _) => Some(decimal_limit(precision))
    _ => None
  }
  {
    data_type,
    layout,
    data,
    aux: [],
    validity: [],
    decimal_bound,
    length: 0,
    has_null: false,
  }
}

///|
pub fn ArrayBuilder::length(self : ArrayBuilder) -> Int32 {
  self.length
}

///|
fn append_bits(out : Array[Byte], value : Int64, width : Int32) -> Unit {
  for i in 0..<width {
    out.push((value >> (i * 8)).to_byte())
  }
}

///|
fn ensure_capacity(current : Int32, added : Int32) -> Unit raise ArrowError {
  if current.to_int64() + added.to_int64() > 2147483647L {
    raise LimitExceeded("array builder exceeds the addressable byte range")
  }
}

///|
fn append_bit(out : Array[Byte], index : Int32, value : Bool) -> Unit {
  let byte = index / 8
  if index % 8 == 0 {
    out.push(b'\x00')
  }
  if value {
    out[byte] = (out[byte].to_int() | (1 << (index % 8))).to_byte()
  }
}

///|
fn ArrayBuilder::append_ticks(
  self : ArrayBuilder,
  width : Int32,
  value : TemporalValue,
) -> Unit raise ArrowError {
  match (self.data_type, value) {
    (Interval(DayTime), DayTime(days, millis)) => {
      append_bits(self.data, days.to_int64(), 4)
      append_bits(self.data, millis.to_int64(), 4)
    }
    (Interval(MonthDayNano), MonthDayNano(months, days, nanos)) => {
      append_bits(self.data, months.to_int64(), 4)
      append_bits(self.data, days.to_int64(), 4)
      append_bits(self.data, nanos, 8)
    }
    (
      Date32
      | Date64
      | Time32(_)
      | Time64(_)
      | Timestamp(_, _)
      | Duration(_)
      | Interval(YearMonth),
      Ticks(ticks),
    ) => {
      validate_ticks(self.data_type, ticks)
      if signed_bits(ticks, width) != ticks {
        raise Invalid("temporal integer does not fit its declared type")
      }
      append_bits(self.data, ticks, width)
    }
    _ => raise Invalid("temporal value does not match the array type")
  }
}

///|
fn ArrayBuilder::append_fixed(
  self : ArrayBuilder,
  width : Int32,
  value : Scalar?,
) -> Unit raise ArrowError {
  ensure_capacity(self.data.length(), width)
  guard value is Some(value) else {
    for _ in 0..<width {
      self.data.push(b'\x00')
    }
    return
  }
  match (self.data_type, value) {
    (Integer(kind), Signed(number)) if kind.is_signed() => {
      if signed_bits(number, width) != number {
        raise Invalid("signed integer does not fit its declared type")
      }
      append_bits(self.data, number, width)
    }
    (Integer(kind), Unsigned(number)) if !kind.is_signed() => {
      if width < 8 && number >> (width * 8) != 0UL {
        raise Invalid("unsigned integer does not fit its declared type")
      }
      append_bits(self.data, number.reinterpret_as_int64(), width)
    }
    (FloatingPoint(Half), Float16Bits(bits)) =>
      append_bits(self.data, bits.to_int().to_int64(), 2)
    (FloatingPoint(Single), Float32(number)) =>
      append_bits(self.data, number.reinterpret_as_int().to_int64(), 4)
    (FloatingPoint(Double), Float64(number)) =>
      append_bits(self.data, number.reinterpret_as_int64(), 8)
    (FixedSizeBinary(_), ByteString(bytes)) => {
      if bytes.length() != width {
        raise Invalid("fixed-size binary value has the wrong width")
      }
      for byte in bytes {
        self.data.push(byte)
      }
    }
    (Decimal(_, _, _), Decimal(number)) => {
      guard self.decimal_bound is Some(bound) else {
        raise Invalid("missing decimal precision")
      }
      if number.abs().compare(bound) >= 0 {
        raise Invalid("decimal value exceeds the declared precision")
      }
      let mask = BigInt::from_int(255)
      let mut remaining = number
      for _ in 0..<width {
        self.data.push(remaining.land(mask).to_uint().to_byte())
        remaining = remaining.shr(8)
      }
    }
    (_, Temporal(temporal)) => self.append_ticks(width, temporal)
    _ => raise Invalid("value does not match the array type")
  }
}

///|
fn ArrayBuilder::variable_bytes(
  self : ArrayBuilder,
  value : Scalar?,
) -> Bytes raise ArrowError {
  match (self.data_type, value) {
    (_, None) => b""
    (Utf8 | LargeUtf8 | Utf8View, Some(Text(text))) => @utf8.encode(text[:])
    (Binary | LargeBinary | BinaryView, Some(ByteString(bytes))) => bytes
    _ => raise Invalid("value does not match the array type")
  }
}

///|
fn ArrayBuilder::append_variable(
  self : ArrayBuilder,
  value : Scalar?,
) -> Unit raise ArrowError {
  let bytes = self.variable_bytes(value)
  match self.layout {
    OffsetSlots(width) => {
      ensure_capacity(self.data.length(), width)
      ensure_capacity(self.aux.length(), bytes.length())
      for byte in bytes {
        self.aux.push(byte)
      }
      append_bits(self.data, self.aux.length().to_int64(), width)
    }
    ViewSlots => {
      ensure_capacity(self.data.length(), 16)
      if bytes.length() > 12 {
        ensure_capacity(self.aux.length(), bytes.length())
      }
      append_bits(self.data, bytes.length().to_int64(), 4)
      if bytes.length() <= 12 {
        for byte in bytes {
          self.data.push(byte)
        }
        for _ in bytes.length()..<12 {
          self.data.push(b'\x00')
        }
      } else {
        for i in 0..<4 {
          self.data.push(bytes[i])
        }
        append_bits(self.data, 0L, 4)
        append_bits(self.data, self.aux.length().to_int64(), 4)
        for byte in bytes {
          self.aux.push(byte)
        }
      }
    }
    _ => raise Invalid("expected a variable-width builder")
  }
}

///|
pub fn ArrayBuilder::append(
  self : ArrayBuilder,
  value : Scalar?,
) -> Unit raise ArrowError {
  ensure_capacity(self.length, 1)
  match self.layout {
    NullSlots =>
      if value is Some(_) {
        raise Invalid("null array accepts only null values")
      }
    BitSlots => {
      let bit = match value {
        Some(Boolean(bit)) => bit
        None => false
        _ => raise Invalid("expected a Boolean value")
      }
      append_bit(self.data, self.length, bit)
    }
    FixedSlots(width) => self.append_fixed(width, value)
    OffsetSlots(_) | ViewSlots => self.append_variable(value)
  }
  if !(self.layout is NullSlots) {
    append_bit(self.validity, self.length, value is Some(_))
  }
  if value is None {
    self.has_null = true
  }
  self.length += 1
}

///|
fn stored_bytes(data : Array[Byte]) -> BufferView {
  Buffer::new(Bytes::from_array(data[:])).view()
}

///|
pub fn ArrayBuilder::finish(self : ArrayBuilder) -> ArrayData raise ArrowError {
  let buffers : ReadOnlyArray[BufferView] = match self.layout {
    NullSlots => []
    OffsetSlots(_) | ViewSlots =>
      [stored_bytes(self.data), stored_bytes(self.aux)]
    _ => [stored_bytes(self.data)]
  }
  let length = self.length.to_int64()
  let validity = if self.has_null && !(self.layout is NullSlots) {
    Some(Bitmap::new(stored_bytes(self.validity), length))
  } else {
    None
  }
  ArrayData::new(self.data_type, length, buffers~, validity?)
}
