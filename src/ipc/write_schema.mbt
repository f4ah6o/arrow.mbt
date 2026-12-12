///|
fn write_integer_layout(kind : @arrow.IntegerType) -> (Int32, Bool) {
  match kind {
    Int8 => (1, true)
    Int16 => (2, true)
    Int32 => (4, true)
    Int64 => (8, true)
    UInt8 => (1, false)
    UInt16 => (2, false)
    UInt32 => (4, false)
    UInt64 => (8, false)
  }
}

///|
fn write_type_tag(kind : @arrow.DataType) -> Int64 raise @arrow.ArrowError {
  match kind {
    Null => 1L
    Integer(_) => 2L
    FloatingPoint(_) => 3L
    Binary => 4L
    Utf8 => 5L
    Boolean => 6L
    Decimal(_, _, _) => 7L
    Date32 | Date64 => 8L
    Time32(_) | Time64(_) => 9L
    Timestamp(_, _) => 10L
    Interval(_) => 11L
    FixedSizeBinary(_) => 15L
    Duration(_) => 18L
    LargeBinary => 19L
    LargeUtf8 => 20L
    _ => raise @arrow.Unsupported("IPC writer type")
  }
}

///|
fn write_time_unit(unit : @arrow.TimeUnit) -> Int64 {
  match unit {
    Second => 0L
    Millisecond => 1L
    Microsecond => 2L
    Nanosecond => 3L
  }
}

///|
fn write_decimal_width(width : @arrow.DecimalWidth) -> Int32 {
  match width {
    Decimal32 => 4
    Decimal64 => 8
    Decimal128 => 16
    Decimal256 => 32
  }
}

///|
fn WireBytes::write_type(
  self : WireBytes,
  kind : @arrow.DataType,
) -> WriteTable raise @arrow.ArrowError {
  match kind {
    Integer(int_kind) => {
      let (width, signed) = write_integer_layout(int_kind)
      let table = self.table([4, 1])
      self.put(table.slots[0], 4, (width * 8).to_int64())
      self.put(table.slots[1], 1, if signed { 1L } else { 0L })
      table
    }
    FloatingPoint(precision) => {
      let table = self.table([2])
      let code = match precision {
        Half => 0L
        Single => 1L
        Double => 2L
      }
      self.put(table.slots[0], 2, code)
      table
    }
    Decimal(width, precision, scale) => {
      let table = self.table([4, 4, 4])
      self.put(table.slots[0], 4, precision.to_int64())
      self.put(table.slots[1], 4, scale.to_int64())
      self.put(table.slots[2], 4, (8 * write_decimal_width(width)).to_int64())
      table
    }
    Date32 | Date64 => {
      let table = self.table([2])
      self.put(table.slots[0], 2, if kind is Date32 { 0L } else { 1L })
      table
    }
    Time32(unit) | Time64(unit) => {
      let table = self.table([2, 4])
      self.put(table.slots[0], 2, write_time_unit(unit))
      self.put(table.slots[1], 4, if kind is Time32(_) { 32L } else { 64L })
      table
    }
    Timestamp(unit, timezone) => {
      // Arrow treats an empty timezone exactly like an absent one.
      let timezone = match timezone {
        Some("") => None
        other => other
      }
      let table = self.table([2, if timezone is Some(_) { 4 } else { 0 }])
      self.put(table.slots[0], 2, write_time_unit(unit))
      if timezone is Some(zone) {
        let string = self.utf8_string(zone[:])
        self.link(table.slots[1], string)
      }
      table
    }
    Interval(unit) => {
      let table = self.table([2])
      let code = match unit {
        YearMonth => 0L
        DayTime => 1L
        MonthDayNano => 2L
      }
      self.put(table.slots[0], 2, code)
      table
    }
    FixedSizeBinary(width) | FixedSizeList(_, width) => {
      let table = self.table([4])
      self.put(table.slots[0], 4, width.to_int64())
      table
    }
    Duration(unit) => {
      let table = self.table([2])
      self.put(table.slots[0], 2, write_time_unit(unit))
      table
    }
    Map(_, keys_sorted) => {
      let table = self.table([1])
      self.put(table.slots[0], 1, if keys_sorted { 1L } else { 0L })
      table
    }
    _ => self.table([])
  }
}

///|
fn WireBytes::write_metadata(
  self : WireBytes,
  entries : ReadOnlyArray[@arrow.KeyValue],
  limit : Int32,
) -> Int32 raise @arrow.ArrowError {
  if entries.length() > limit {
    raise @arrow.LimitExceeded("IPC writer metadata entry limit")
  }
  let vector = self.vector(entries.length(), 4, 4)
  for index, entry in entries {
    guard entry.value is Some(bytes) else {
      raise @arrow.Unsupported("IPC writer requires metadata values")
    }
    let table = self.table([4, 4])
    self.link(vector + 4 + 4 * index, table.pos)
    let key = self.string(entry.key)
    self.link(table.slots[0], key)
    let value = self.string(bytes)
    self.link(table.slots[1], value)
  }
  vector
}

///|
fn check_writer_schema(
  schema : @arrow.Schema,
  limits : ReadLimits,
  nested_dictionaries~ : Bool = false,
  allow_fixed_size_list~ : Bool = false,
  allow_large_list~ : Bool = false,
  allow_struct_large_list~ : Bool = false,
) -> Unit raise @arrow.ArrowError {
  let mut fields_left = limits.max_fields
  for field in schema.fields {
    if fields_left == 0 || limits.max_depth < 1 {
      raise @arrow.LimitExceeded("IPC writer field or depth limit")
    }
    fields_left -= 1
    match field.data_type {
      FixedSizeList(child, _) => {
        if !allow_fixed_size_list ||
          !(child.data_type
          is (FloatingPoint(Half | Single | Double) | Integer(_))) {
          raise @arrow.Unsupported("IPC writer type")
        }
        field.data_type.validate()
        fields_left -= writer_field_count(1, 2, fields_left, limits)
      }
      LargeList(element) => {
        if !allow_large_list {
          raise @arrow.Unsupported("IPC writer type")
        }
        fields_left -= writer_field_count(1, 2, fields_left, limits)
        ignore(write_type_tag(element.data_type))
      }
      List(element) => {
        fields_left -= writer_field_count(1, 2, fields_left, limits)
        match element.data_type {
          Struct(leaves) => {
            fields_left -= writer_field_count(
              leaves.length(),
              3,
              fields_left,
              limits,
            )
            for leaf in leaves {
              if !nested_dictionaries ||
                !(leaf.data_type is Dictionary(_, Utf8, _)) {
                ignore(write_type_tag(leaf.data_type))
              }
            }
          }
          Dictionary(_, Utf8, _) if nested_dictionaries => ()
          scalar => ignore(write_type_tag(scalar))
        }
      }
      Struct(members) => {
        fields_left -= writer_field_count(
          members.length(),
          2,
          fields_left,
          limits,
        )
        for child in members {
          match child.data_type {
            List(element) | LargeList(element) => {
              if child.data_type is LargeList(_) && !allow_struct_large_list {
                raise @arrow.Unsupported("IPC writer type")
              }
              fields_left -= writer_field_count(1, 3, fields_left, limits)
              ignore(write_type_tag(element.data_type))
            }
            scalar => ignore(write_type_tag(scalar))
          }
        }
      }
      Map(entries, _) => {
        field.data_type.validate()
        guard entries.data_type is Struct([key, value]) else {
          raise @arrow.Invalid("IPC writer Map requires key and value fields")
        }
        if key.data_type != Utf8 {
          raise @arrow.Unsupported("IPC writer Map requires Utf8 keys")
        }
        ignore(write_type_tag(value.data_type))
        fields_left -= writer_field_count(3, 3, fields_left, limits)
      }
      _ => ()
    }
  }
}

///|
fn writer_field_count(
  count : Int32,
  depth : Int32,
  remaining : Int32,
  limits : ReadLimits,
) -> Int32 raise @arrow.ArrowError {
  if count > remaining || (count != 0 && depth > limits.max_depth) {
    raise @arrow.LimitExceeded("IPC writer field or depth limit")
  }
  count
}

///|
fn WireBytes::write_field(
  self : WireBytes,
  field : @arrow.Field,
  dictionary_id : Int64,
  limits : ReadLimits,
  child_dictionary_ids? : Map[Int32, Int64],
) -> Int32 raise @arrow.ArrowError {
  let (kind, dictionary) = match field.data_type {
    Dictionary(indices, (Utf8 | Integer(Int64)) as values, ordered) =>
      (values, Some((indices, ordered)))
    Dictionary(_, _, _) =>
      raise @arrow.Unsupported("IPC writer requires Utf8 dictionary values")
    other => (other, None)
  }
  let tag = match kind {
    List(_) => 12L
    Struct(_) => 13L
    FixedSizeList(_, _) => 16L
    Map(_, _) => 17L
    LargeList(_) => 21L
    // The nested and LZ4 schema checks use write_type_tag, which excludes Views.
    BinaryView => 23L
    Utf8View => 24L
    _ => write_type_tag(kind)
  }
  let has_children = kind
    is (List(_) | LargeList(_) | Struct(_) | FixedSizeList(_, _) | Map(_, _))
  let item = self.table([
    4,
    1,
    1,
    4,
    if dictionary is Some(_) {
      4
    } else {
      0
    },
    if has_children {
      4
    } else {
      0
    },
    if field.metadata.is_empty() {
      0
    } else {
      4
    },
  ])
  self.put(item.slots[1], 1, if field.nullable { 1L } else { 0L })
  self.put(item.slots[2], 1, tag)
  let name = self.utf8_string(field.name[:])
  self.link(item.slots[0], name)
  let kind_table = self.write_type(kind)
  self.link(item.slots[3], kind_table.pos)
  if dictionary is Some((indices, ordered)) {
    let encoding = self.table([8, 4, 1])
    self.link(item.slots[4], encoding.pos)
    self.put(encoding.slots[0], 8, dictionary_id)
    let index_type = self.write_type(Integer(indices))
    self.link(encoding.slots[1], index_type.pos)
    self.put(encoding.slots[2], 1, if ordered { 1L } else { 0L })
  }
  if has_children {
    let fields = kind.children()
    let children = self.vector(fields.length(), 4, 4)
    self.link(item.slots[5], children)
    for child_index, child in fields {
      let encoded = if kind is List({ data_type: Struct(_), .. }) {
        // These IDs belong to Struct members. A direct List dictionary
        // uses child index zero in the lookup below.
        self.write_field(child, dictionary_id, limits, child_dictionary_ids?)
      } else {
        let id = match child_dictionary_ids {
          Some(ids) => ids.get(child_index).unwrap_or(dictionary_id)
          None => dictionary_id
        }
        self.write_field(child, id, limits)
      }
      self.link(children + 4 + 4 * child_index, encoded)
    }
  }
  if !field.metadata.is_empty() {
    let metadata = self.write_metadata(field.metadata, limits.max_fields)
    self.link(item.slots[6], metadata)
  }
  item.pos
}

///|
fn WireBytes::write_schema(
  self : WireBytes,
  schema : @arrow.Schema,
  limits : ReadLimits,
  nested_ids? : Map[Int32, Map[Int32, Int64]],
) -> Int32 raise @arrow.ArrowError {
  let table = self.table([0, 4, if schema.metadata.is_empty() { 0 } else { 4 }])
  let fields = self.vector(schema.fields.length(), 4, 4)
  self.link(table.slots[1], fields)
  if !schema.metadata.is_empty() {
    let metadata = self.write_metadata(schema.metadata, limits.max_fields)
    self.link(table.slots[2], metadata)
  }
  for index, field in schema.fields {
    let child_dictionary_ids = match nested_ids {
      Some(ids) => ids.get(index)
      None => None
    }
    let item = self.write_field(
      field,
      index.to_int64(),
      limits,
      child_dictionary_ids?,
    )
    self.link(fields + 4 + 4 * index, item)
  }
  table.pos
}
