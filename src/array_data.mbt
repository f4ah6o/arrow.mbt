///|
/// An Arrow array's physical buffers and child arrays.
///
/// `buffers` contains the data buffers in Arrow layout order, without the
/// optional validity bitmap. `offset + i` locates logical slot `i` in this
/// array's buffers. A position obtained for a child is relative to that
/// child's logical start. Apply the child's own offset at its buffer access.
pub struct ArrayData {
  data_type : DataType
  length : Int64
  offset : Int64
  validity : Bitmap?
  buffers : ReadOnlyArray[BufferView]
  children : ReadOnlyArray[ArrayData]
  dictionary : ArrayData?
}

///|
pub fn ArrayData::new(
  data_type : DataType,
  length : Int64,
  offset~ : Int64 = 0L,
  validity? : Bitmap,
  buffers~ : ReadOnlyArray[BufferView] = [],
  children~ : ReadOnlyArray[ArrayData] = [],
  dictionary? : ArrayData,
) -> ArrayData raise ArrowError {
  let end = checked_end(offset, length)
  data_type.validate()
  let array = {
    data_type,
    length,
    offset,
    validity,
    buffers,
    children,
    dictionary,
  }
  array.validate_layout(end)
  array
}

///|
/// Slices in parent-local coordinates while retaining the original buffers,
/// child views and dictionary view.
pub fn ArrayData::slice(
  self : ArrayData,
  offset : Int64,
  length : Int64,
) -> ArrayData raise ArrowError {
  check_range(offset, length, self.length)
  { ..self, offset: self.offset + offset, length, }
}

///|
/// Returns the validity convention for types that use a validity bitmap.
/// Null, union and run-end encoded arrays have no top-level validity bitmap.
pub fn ArrayData::validity_view(self : ArrayData) -> ValidityBitmap? {
  match self.data_type {
    Null | Union(_, _, _) | RunEndEncoded(_, _) => None
    _ =>
      match self.validity {
        None => Some({ bitmap: None, length: self.length, })
        Some(bitmap) =>
          Some(
            ValidityBitmap::from_bitmap({
              ..bitmap,
              bit_offset: bitmap.bit_offset + self.offset,
              length: self.length,
            }),
          )
      }
  }
}

///|
fn ArrayData::validate_layout(
  self : ArrayData,
  end : Int64,
) -> Unit raise ArrowError {
  if self.validity is Some(bits) {
    match self.data_type {
      Null | Union(_, _, _) | RunEndEncoded(_, _) =>
        raise Invalid("this layout does not have a validity buffer")
      _ => check_range(self.offset, self.length, bits.length)
    }
  }
  let fields = self.data_type.children()
  if fields.length() != self.children.length() {
    raise Invalid("unexpected number of child arrays")
  }
  for i in 0..<fields.length() {
    if fields[i].data_type != self.children[i].data_type {
      raise Invalid("child array type differs from the schema")
    }
  }
  match (self.data_type, self.dictionary) {
    (Dictionary(_, values, _), Some(dictionary)) if dictionary.data_type ==
      values => ()
    (Dictionary(_, _, _), _) =>
      raise Invalid("missing or incompatible dictionary values")
    (_, Some(_)) => raise Invalid("unexpected dictionary values")
    _ => ()
  }

  match self.data_type {
    Null => self.require_buffers(0)
    Boolean => {
      self.require_buffers(1)
      check_range(0L, end, self.buffers[0].length.to_int64() * 8L)
    }
    Struct(_) => {
      self.require_buffers(0)
      for child in self.children {
        check_range(0L, end, child.length)
      }
    }
    FixedSizeList(_, size) => {
      self.require_buffers(0)
      let size = size.to_int64()
      if size != 0L && end > @int64.MAX_VALUE / size {
        raise LimitExceeded("fixed-size list child extent exceeds Int64")
      }
      check_range(0L, end * size, self.children[0].length)
    }
    Binary | Utf8 => self.validate_binary(end, 4)
    LargeBinary | LargeUtf8 => self.validate_binary(end, 8)
    BinaryView | Utf8View => self.validate_binary_view(end)
    List(_) => self.validate_list(end, 4)
    Map(_, _) => {
      self.validate_list(end, 4)
      let entries = self.children[0]
      entries.require_non_null(0L, entries.length)
      entries.children[0].require_non_null(entries.offset, entries.length)
    }
    LargeList(_) => self.validate_list(end, 8)
    ListView(_) => self.validate_list_view(end, 4)
    LargeListView(_) => self.validate_list_view(end, 8)
    Union(mode, codes, _) => self.validate_union(end, mode, codes)
    Dictionary(index, _, _) => self.validate_dictionary(end, index)
    RunEndEncoded(_, _) => self.validate_runs(end)
    _ => {
      self.require_buffers(1)
      require_slots(self.buffers[0], end, fixed_width(self.data_type))
    }
  }
}

///|
fn ArrayData::require_buffers(
  self : ArrayData,
  count : Int32,
) -> Unit raise ArrowError {
  if self.buffers.length() != count {
    raise Invalid("unexpected number of data buffers")
  }
}

///|
fn require_slots(
  buffer : BufferView,
  slots : Int64,
  width : Int32,
) -> Unit raise ArrowError {
  if width > 0 && slots > buffer.length.to_int64() / width.to_int64() {
    raise Invalid("data buffer is too short for its physical layout")
  }
}

///|
fn fixed_width(data_type : DataType) -> Int32 raise ArrowError {
  match data_type {
    Integer(integer) => integer.width()
    FloatingPoint(Half) => 2
    FloatingPoint(Single)
    | Date32
    | Time32(_)
    | Interval(YearMonth)
    | Decimal(Decimal32, _, _) => 4
    FloatingPoint(Double)
    | Date64
    | Time64(_)
    | Timestamp(_, _)
    | Duration(_)
    | Interval(DayTime)
    | Decimal(Decimal64, _, _) => 8
    Interval(MonthDayNano) | Decimal(Decimal128, _, _) => 16
    Decimal(Decimal256, _, _) => 32
    FixedSizeBinary(width) => width
    _ => raise Unsupported("layout has no fixed byte width")
  }
}

///|
fn slot_bits(buffer : BufferView, index : Int64, width : Int32) -> Int64 {
  buffer.read_le((index * width.to_int64()).to_int(), width)
}

///|
fn signed_bits(bits : Int64, width : Int32) -> Int64 {
  let shift = 64 - width * 8
  bits << shift >> shift
}

///|
fn ArrayData::physical_valid(self : ArrayData, index : Int64) -> Bool {
  match self.validity {
    None => true
    Some(bits) => bits.get(index) == Some(true)
  }
}

///|
fn ArrayData::require_non_null(
  self : ArrayData,
  offset : Int64,
  length : Int64,
) -> Unit raise ArrowError {
  if self.data_type is Null && length > 0L {
    raise Invalid("map entries and keys must not contain nulls")
  }
  if self.validity is Some(bits) {
    let start = self.offset + offset
    for i in start..<(start + length) {
      if bits.get(i) != Some(true) {
        raise Invalid("map entries and keys must not contain nulls")
      }
    }
  }
}

///|
fn ArrayData::validate_offsets(
  self : ArrayData,
  end : Int64,
  width : Int32,
  limit : Int64,
) -> Unit raise ArrowError {
  let offsets = self.buffers[0]
  if self.length == 0L && offsets.length == 0 {
    return
  }
  require_slots(offsets, checked_end(end, 1L), width)
  let mut previous = 0L
  for i in self.offset..<(end + 1L) {
    let offset = signed_bits(slot_bits(offsets, i, width), width)
    if offset < previous || offset > limit {
      raise Invalid("offsets must be ordered within the referenced data")
    }
    previous = offset
  }
}

///|
fn ArrayData::validate_binary(
  self : ArrayData,
  end : Int64,
  width : Int32,
) -> Unit raise ArrowError {
  self.require_buffers(2)
  self.validate_offsets(end, width, self.buffers[1].length.to_int64())
}

///|
fn ArrayData::validate_list(
  self : ArrayData,
  end : Int64,
  width : Int32,
) -> Unit raise ArrowError {
  self.require_buffers(1)
  self.validate_offsets(end, width, self.children[0].length)
}

///|
fn ArrayData::validate_list_view(
  self : ArrayData,
  end : Int64,
  width : Int32,
) -> Unit raise ArrowError {
  self.require_buffers(2)
  let offsets = self.buffers[0]
  let sizes = self.buffers[1]
  require_slots(offsets, end, width)
  require_slots(sizes, end, width)
  for i in self.offset..<end {
    let offset = signed_bits(slot_bits(offsets, i, width), width)
    let size = signed_bits(slot_bits(sizes, i, width), width)
    check_range(offset, size, self.children[0].length)
  }
}

///|
fn ArrayData::validate_binary_view(
  self : ArrayData,
  end : Int64,
) -> Unit raise ArrowError {
  if self.buffers.is_empty() {
    raise Invalid("binary view requires a view buffer")
  }
  let views = self.buffers[0]
  require_slots(views, end, 16)
  for i in self.offset..<end {
    if !self.physical_valid(i) {
      continue
    }
    let slot = (i * 16L).to_int()
    let length = views.read_le(slot, 4).to_int()
    if length < 0 {
      raise Invalid("negative binary view length")
    }
    if length <= 12 {
      for padding in (slot + 4 + length)..<(slot + 16) {
        if views.byte_at(padding) != b'\x00' {
          raise Invalid("nonzero padding in inline binary view")
        }
      }
    } else {
      let index = views.read_le(slot + 8, 4).to_int()
      let offset = views.read_le(slot + 12, 4).to_int()
      if index < 0 || index >= self.buffers.length() - 1 {
        raise Invalid("binary view refers to a missing data buffer")
      }
      let data = self.buffers[index + 1]
      check_range(offset.to_int64(), length.to_int64(), data.length.to_int64())
      if views.read_le(slot + 4, 4) != data.read_le(offset, 4) {
        raise Invalid("binary view prefix differs from its data")
      }
    }
  }
}

///|
fn ArrayData::validate_union(
  self : ArrayData,
  end : Int64,
  mode : UnionMode,
  codes : ReadOnlyArray[Int32],
) -> Unit raise ArrowError {
  self.require_buffers(if mode == Dense { 2 } else { 1 })
  let ids = self.buffers[0]
  require_slots(ids, end, 1)
  if mode == Dense {
    require_slots(self.buffers[1], end, 4)
  } else {
    for child in self.children {
      check_range(0L, end, child.length)
    }
  }
  let child_by_code = FixedArray::make(256, -1)
  let last_offsets = FixedArray::make(self.children.length(), -1L)
  for i, code in codes {
    child_by_code[code] = i
  }
  for i in self.offset..<end {
    let child = child_by_code[ids.byte_at(i.to_int()).to_int()]
    if child < 0 {
      raise Invalid("unknown union type code")
    }
    if mode == Dense {
      let offset = signed_bits(slot_bits(self.buffers[1], i, 4), 4)
      check_range(offset, 1L, self.children[child].length)
      if offset < last_offsets[child] {
        raise Invalid("dense union offsets must be ordered within each child")
      }
      last_offsets[child] = offset
    }
  }
}

///|
fn ArrayData::validate_dictionary(
  self : ArrayData,
  end : Int64,
  index : IntegerType,
) -> Unit raise ArrowError {
  let dictionary = match self.dictionary {
    Some(values) => values
    None => raise Invalid("missing dictionary values")
  }
  self.require_buffers(1)
  let indices = self.buffers[0]
  let width = index.width()
  require_slots(indices, end, width)
  for i in self.offset..<end {
    if self.physical_valid(i) {
      let bits = slot_bits(indices, i, width)
      let value = if index.is_signed() {
        signed_bits(bits, width)
      } else {
        bits
      }
      if value < 0L || value >= dictionary.length {
        raise Invalid("dictionary index outside its values")
      }
    }
  }
}

///|
fn ArrayData::validate_runs(
  self : ArrayData,
  end : Int64,
) -> Unit raise ArrowError {
  self.require_buffers(0)
  let runs = self.children[0]
  if runs.length != self.children[1].length {
    raise Invalid("run-end and value child lengths differ")
  }
  let (width, max_end) = match runs.data_type {
    Integer(Int16) => (2, 32767L)
    Integer(Int32) => (4, 2147483647L)
    Integer(Int64) => (8, @int64.MAX_VALUE)
    _ => raise Invalid("invalid run-end integer type")
  }
  if end > max_end {
    raise Invalid("run-end array offset plus length exceeds the run-end type")
  }
  if runs.length == 0L {
    if self.length != 0L {
      raise Invalid("non-empty run-end array requires runs")
    }
    return
  }
  let mut previous = 0L
  for i in runs.offset..<(runs.offset + runs.length) {
    let current = signed_bits(slot_bits(runs.buffers[0], i, width), width)
    if !runs.physical_valid(i) || current <= previous {
      raise Invalid(
        "run ends must be non-null, positive and strictly increasing",
      )
    }
    previous = current
  }
  if previous < end {
    raise Invalid("run ends do not cover the array range")
  }
}
