///|
fn read_bits(
  data : @arrow.BufferView,
  offset : Int32,
  width : Int32,
) -> Int64 raise @arrow.ArrowError {
  let bytes = data.slice(offset, width)
  let mut bits = 0L
  for i in 0..<width {
    bits = bits | (bytes.get(i).unwrap().to_int().to_int64() << (8 * i))
  }
  bits
}

///|
fn signed(
  data : @arrow.BufferView,
  offset : Int32,
  width : Int32,
) -> Int64 raise @arrow.ArrowError {
  let shift = 64 - 8 * width
  read_bits(data, offset, width) << shift >> shift
}

///|
fn bounded(value : Int64, available : Int32) -> Int32 raise @arrow.ArrowError {
  if value < 0L || value > available.to_int64() {
    raise @arrow.Invalid("IPC range outside the containing buffer")
  }
  value.to_int()
}

///|
fn follow(
  data : @arrow.BufferView,
  offset : Int32,
) -> Int32 raise @arrow.ArrowError {
  let distance = read_bits(data, offset, 4)
  if distance < 4L {
    raise @arrow.Invalid("invalid FlatBuffer relative offset")
  }
  bounded(offset.to_int64() + distance, data.length - 4)
}

///|
priv struct Table {
  data : @arrow.BufferView
  pos : Int32
  vtable : Int32
  vsize : Int32
  size : Int32
}

///|
fn Table::new(
  data : @arrow.BufferView,
  pos : Int32,
) -> Table raise @arrow.ArrowError {
  let distance = signed(data, pos, 4)
  if distance == 0L {
    raise @arrow.Invalid("missing FlatBuffer vtable")
  }
  let vtable = bounded(pos.to_int64() - distance, data.length - 4)
  let vsize = read_bits(data, vtable, 2).to_int()
  let size = read_bits(data, vtable + 2, 2).to_int()
  if vsize < 4 ||
    vsize % 2 != 0 ||
    vsize > data.length - vtable ||
    size < 4 ||
    size > data.length - pos {
    raise @arrow.Invalid("invalid FlatBuffer table extent")
  }
  { data, pos, vtable, vsize, size, }
}

///|
fn Table::root(data : @arrow.BufferView) -> Table raise @arrow.ArrowError {
  Table::new(data, follow(data, 0))
}

///|
fn Table::slot(
  self : Table,
  index : Int32,
  width : Int32,
) -> Int32? raise @arrow.ArrowError {
  let key = 4 + 2 * index
  if key >= self.vsize {
    return None
  }
  let offset = read_bits(self.data, self.vtable + key, 2).to_int()
  if offset == 0 {
    return None
  }
  if offset < 4 || offset > self.size - width {
    raise @arrow.Invalid("FlatBuffer field extends outside its table")
  }
  Some(self.pos + offset)
}

///|
fn Table::number(
  self : Table,
  index : Int32,
  width : Int32,
  default : Int64,
) -> Int64 raise @arrow.ArrowError {
  match self.slot(index, width) {
    Some(pos) => signed(self.data, pos, width)
    None => default
  }
}

///|
fn Table::flag(self : Table, index : Int32) -> Bool raise @arrow.ArrowError {
  match self.number(index, 1, 0L) {
    0L => false
    1L => true
    _ => raise @arrow.Invalid("invalid FlatBuffer Boolean")
  }
}

///|
fn Table::reference(
  self : Table,
  index : Int32,
) -> Int32? raise @arrow.ArrowError {
  self.slot(index, 4).map(pos => follow(self.data, pos))
}

///|
fn Table::sub(self : Table, index : Int32) -> Table? raise @arrow.ArrowError {
  self.reference(index).map(pos => Table::new(self.data, pos))
}

///|
fn Table::required_table(
  self : Table,
  index : Int32,
) -> Table raise @arrow.ArrowError {
  guard self.sub(index) is Some(value) else {
    raise @arrow.Invalid("missing FlatBuffer table")
  }
  value
}

///|
fn Table::string(self : Table, index : Int32) -> Bytes? raise @arrow.ArrowError {
  guard self.reference(index) is Some(pos) else { return None }
  let size = bounded(read_bits(self.data, pos, 4), self.data.length - pos - 5)
  if self.data.get(pos + 4 + size) != Some(b'\x00') {
    raise @arrow.Invalid("unterminated FlatBuffer string")
  }
  Some(self.data.slice(pos + 4, size).as_bytes_view().to_owned())
}

///|
fn Table::text(self : Table, index : Int32) -> String? raise @arrow.ArrowError {
  guard self.string(index) is Some(bytes) else { return None }
  let value = @utf8.decode(bytes[:]) catch {
    _ => raise @arrow.Invalid("invalid UTF-8 in IPC schema")
  }
  Some(value)
}

///|
priv struct Vector {
  data : @arrow.BufferView
  start : Int32
  count : Int32
  width : Int32
}

///|
fn Table::vector(
  self : Table,
  index : Int32,
  width : Int32,
  limit : Int32,
) -> Vector raise @arrow.ArrowError {
  guard self.reference(index) is Some(pos) else {
    return { data: self.data, start: 0, count: 0, width, }
  }
  let count = bounded(
    read_bits(self.data, pos, 4),
    (self.data.length - pos - 4) / width,
  )
  if count > limit {
    raise @arrow.LimitExceeded("IPC metadata vector limit")
  }
  { data: self.data, start: pos + 4, count, width, }
}

///|
fn Vector::position(
  self : Vector,
  index : Int32,
) -> Int32 raise @arrow.ArrowError {
  if index < 0 || index >= self.count {
    raise @arrow.Invalid("IPC metadata vector exhausted")
  }
  self.start + index * self.width
}

///|
fn Vector::table(self : Vector, index : Int32) -> Table raise @arrow.ArrowError {
  Table::new(self.data, follow(self.data, self.position(index)))
}
