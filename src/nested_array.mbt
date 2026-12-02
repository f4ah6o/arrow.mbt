///|
/// A row from a nested array, represented by shared child slices.
pub(all) enum NestedValue {
  Elements(ArrayData)
  Fields(ReadOnlyArray[ArrayData])
  Selected(Int32, ArrayData)
  Value(ArrayData)
}

///|
pub struct NestedArray {
  data : ArrayData
}

///|
pub fn NestedArray::new(data : ArrayData) -> NestedArray raise ArrowError {
  match data.data_type {
    List(_)
    | LargeList(_)
    | ListView(_)
    | LargeListView(_)
    | FixedSizeList(_, _)
    | Map(_, _)
    | Struct(_)
    | Union(_, _, _)
    | Dictionary(_, _, _)
    | RunEndEncoded(_, _) => { data, }
    _ => raise Invalid("expected a nested, dictionary or run-end encoded array")
  }
}

///|
pub fn NestedArray::slice(
  self : NestedArray,
  offset : Int64,
  length : Int64,
) -> NestedArray raise ArrowError {
  { data: self.data.slice(offset, length), }
}

///|
fn ArrayData::list_elements(
  self : ArrayData,
  slot : Int64,
  width : Int32,
  list_view : Bool,
) -> ArrayData raise ArrowError {
  let start = slot_bits(self.buffers[0], slot, width)
  let count = if list_view {
    slot_bits(self.buffers[1], slot, width)
  } else {
    slot_bits(self.buffers[0], slot + 1L, width) - start
  }
  self.children[0].slice(start, count)
}

///|
fn ArrayData::find_run(
  self : ArrayData,
  slot : Int64,
) -> Int64 raise ArrowError {
  let ends = self.children[0]
  let width = fixed_width(ends.data_type)
  let mut lo = 0L
  let mut hi = ends.length
  while lo < hi {
    let mid = lo + (hi - lo) / 2L
    if ends.fixed_bits(ends.offset + mid, width) > slot {
      hi = mid
    } else {
      lo = mid + 1L
    }
  }
  lo
}

///|
fn ArrayData::union_location(
  self : ArrayData,
  slot : Int64,
  mode : UnionMode,
  codes : ReadOnlyArray[Int32],
) -> (Int32, Int64) raise ArrowError {
  let code = self.buffers[0].byte_at(slot.to_int()).to_int()
  guard codes.search(code) is Some(child) else {
    raise Invalid("invalid union type code")
  }
  let position = if mode == Dense {
    slot_bits(self.buffers[1], slot, 4)
  } else {
    slot
  }
  (child, position)
}

///|
fn ArrayData::dictionary_location(
  self : ArrayData,
  slot : Int64,
  kind : IntegerType,
) -> (ArrayData, Int64) raise ArrowError {
  guard self.dictionary is Some(dictionary) else {
    raise Invalid("missing dictionary")
  }
  (dictionary, self.fixed_bits(slot, kind.width()))
}

///|
pub fn NestedArray::get(
  self : NestedArray,
  index : Int64,
) -> NestedValue? raise ArrowError {
  let data = self.data
  guard data.typed_slot(index) is Some(slot) else { return None }
  let value : NestedValue = match data.data_type {
    List(_) | Map(_, _) => Elements(data.list_elements(slot, 4, false))
    LargeList(_) => Elements(data.list_elements(slot, 8, false))
    ListView(_) => Elements(data.list_elements(slot, 4, true))
    LargeListView(_) => Elements(data.list_elements(slot, 8, true))
    FixedSizeList(_, size) =>
      Elements(data.children[0].slice(slot * size.to_int64(), size.to_int64()))
    Struct(_) => Fields(data.children.map(child => child.slice(slot, 1L)))
    Union(mode, codes, _) => {
      let (child, position) = data.union_location(slot, mode, codes)
      Selected(child, data.children[child].slice(position, 1L))
    }
    Dictionary(kind, _, _) => {
      let (dictionary, position) = data.dictionary_location(slot, kind)
      Value(dictionary.slice(position, 1L))
    }
    RunEndEncoded(_, _) =>
      Value(data.children[1].slice(data.find_run(slot), 1L))
    _ => raise Invalid("expected a nested array")
  }
  Some(value)
}
