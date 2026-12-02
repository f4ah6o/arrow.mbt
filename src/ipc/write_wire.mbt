///|
/// Small forward-only FlatBuffers/IPC byte builder. Offsets point from their
/// aligned scalar field to objects appended later; vtables precede objects.
priv struct WireBytes {
  bytes : Array[Byte]
  limit : Int32
}

///|
fn WireBytes::new(limit : Int32) -> WireBytes {
  { bytes: [], limit, }
}

///|
fn WireBytes::space(
  self : WireBytes,
  size : Int32,
) -> Unit raise @arrow.ArrowError {
  if size < 0 || size > self.limit - self.bytes.length() {
    raise @arrow.LimitExceeded("IPC writer byte limit")
  }
}

///|
fn WireBytes::reserve(
  self : WireBytes,
  size : Int32,
) -> Int32 raise @arrow.ArrowError {
  self.space(size)
  let pos = self.bytes.length()
  for _ in 0..<size {
    self.bytes.push(b'\x00')
  }
  pos
}

///|
fn WireBytes::align(
  self : WireBytes,
  alignment : Int32,
  lead~ : Int32 = 0,
) -> Unit raise @arrow.ArrowError {
  let remainder = (self.bytes.length() + lead) % alignment
  if remainder != 0 {
    ignore(self.reserve(alignment - remainder))
  }
}

///|
fn WireBytes::put(
  self : WireBytes,
  pos : Int32,
  size : Int32,
  value : Int64,
) -> Unit {
  for i in 0..<size {
    self.bytes[pos + i] = (value >> (8 * i)).to_byte()
  }
}

///|
fn WireBytes::number(
  self : WireBytes,
  size : Int32,
  value : Int64,
) -> Unit raise @arrow.ArrowError {
  let pos = self.reserve(size)
  self.put(pos, size, value)
}

///|
fn WireBytes::append(
  self : WireBytes,
  data : BytesView,
) -> Unit raise @arrow.ArrowError {
  self.space(data.length())
  for byte in data {
    self.bytes.push(byte)
  }
}

///|
fn WireBytes::append_wire(
  self : WireBytes,
  data : WireBytes,
) -> Unit raise @arrow.ArrowError {
  self.space(data.bytes.length())
  for byte in data.bytes {
    self.bytes.push(byte)
  }
}

///|
priv struct WriteTable {
  pos : Int32
  slots : Array[Int32]
}

///|
/// Each slot is a primitive scalar, a four-byte offset, or absent (width 0).
fn WireBytes::table(
  self : WireBytes,
  widths : ArrayView[Int32],
) -> WriteTable raise @arrow.ArrowError {
  let positions = []
  let mut size = 4
  let mut alignment = 4
  for width in widths {
    if width == 0 {
      positions.push(0)
    } else {
      let remainder = size % width
      if remainder != 0 {
        size += width - remainder
      }
      positions.push(size)
      size += width
      if width > alignment {
        alignment = width
      }
    }
  }
  self.align(2)
  let vtable_size = 4 + 2 * widths.length()
  let vtable = self.reserve(vtable_size)
  self.align(alignment)
  let pos = self.reserve(size)
  self.put(vtable, 2, vtable_size.to_int64())
  self.put(vtable + 2, 2, size.to_int64())
  for index, slot in positions {
    self.put(vtable + 4 + 2 * index, 2, slot.to_int64())
  }
  self.put(pos, 4, (pos - vtable).to_int64())
  { pos, slots: positions.map(slot => pos + slot), }
}

///|
fn WireBytes::link(self : WireBytes, location : Int32, target : Int32) -> Unit {
  self.put(location, 4, (target - location).to_int64())
}

///|
/// The returned position is the vector's four-byte length, followed by elements.
fn WireBytes::vector(
  self : WireBytes,
  count : Int32,
  size : Int32,
  alignment : Int32,
) -> Int32 raise @arrow.ArrowError {
  self.align(alignment, lead=4)
  let pos = self.reserve(4 + count * size)
  self.put(pos, 4, count.to_int64())
  pos
}

///|
fn WireBytes::string(
  self : WireBytes,
  data : Bytes,
) -> Int32 raise @arrow.ArrowError {
  self.align(4)
  let pos = self.bytes.length()
  self.number(4, data.length().to_int64())
  self.append(data[:])
  self.number(1, 0L)
  pos
}
