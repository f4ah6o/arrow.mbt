///|
/// Checks a row's own validity bit. Null-typed rows are always physically
/// null. This operation does not look up dictionary, union or run values.
pub fn ArrayData::is_physically_null(
  self : ArrayData,
  index : Int64,
) -> Bool raise ArrowError {
  self.typed_slot(index) is None
}

///|
/// Checks this row and any encoded value it selects. An ordinary list or
/// struct can be valid even when one of its members is null.
pub fn ArrayData::is_logically_null(
  self : ArrayData,
  index : Int64,
) -> Bool raise ArrowError {
  guard self.typed_slot(index) is Some(slot) else { return true }
  match self.data_type {
    Dictionary(kind, _, _) => {
      let (dictionary, position) = self.dictionary_location(slot, kind)
      dictionary.is_logically_null(position)
    }
    Union(mode, codes, _) => {
      let (child, position) = self.union_location(slot, mode, codes)
      self.children[child].is_logically_null(position)
    }
    RunEndEncoded(_, _) =>
      self.children[1].is_logically_null(self.find_run(slot))
    _ => false
  }
}

///|
fn ArrayData::has_encoded_nulls(self : ArrayData) -> Bool raise ArrowError {
  if self.length == 0L {
    return false
  }
  match self.data_type {
    RunEndEncoded(_, _) => {
      let start = self.find_run(self.offset)
      let stop = self.find_run(self.offset + self.length - 1L)
      for run in start..<=stop {
        if self.children[1].is_logically_null(run) {
          return true
        }
      }
    }
    Dictionary(_, _, _) | Union(_, _, _) =>
      for index in 0L..<self.length {
        if self.is_logically_null(index) {
          return true
        }
      }
    _ => ()
  }
  false
}

///|
/// Validates logical values in this view and the retained child views.
/// All logical slots of each retained child or dictionary view are checked,
/// including slots not selected by the parent. Null leaf slots are ignored.
/// Construction checks physical layout independently of this operation.
pub fn ArrayData::validate_full(self : ArrayData) -> Unit raise ArrowError {
  match self.data_type {
    Utf8 | LargeUtf8 | Utf8View => StringArray::new(self).validate()
    Decimal(_, _, _) => DecimalArray::new(self).validate()
    Date64 | Time32(_) | Time64(_) => TemporalArray::new(self).validate()
    _ => ()
  }
  for child in self.children {
    child.validate_full()
  }
  if self.dictionary is Some(dictionary) {
    dictionary.validate_full()
  }
}
