///|
/// Limits for one reader. Sizes are in bytes, counts are per message or schema.
pub(all) struct ReadLimits {
  max_metadata_bytes : Int32
  // Caps each wire body, decoded body and the stream's dictionary merge copies.
  max_body_bytes : Int32
  max_messages : Int32
  max_fields : Int32
  max_depth : Int32
  max_rows : Int64
  max_values_per_batch : Int64
}

///|
pub fn ReadLimits::default() -> ReadLimits {
  {
    max_metadata_bytes: 16 * 1024 * 1024,
    max_body_bytes: 256 * 1024 * 1024,
    max_messages: 4096,
    max_fields: 4096,
    max_depth: 64,
    max_rows: 1000000L,
    max_values_per_batch: 8000000L,
  }
}

///|
fn ReadLimits::check(self : ReadLimits) -> Unit raise @arrow.ArrowError {
  if self.max_metadata_bytes < 0 ||
    self.max_body_bytes < 0 ||
    self.max_messages < 0 ||
    self.max_fields < 0 ||
    self.max_depth < 0 ||
    self.max_depth > 64 ||
    self.max_rows < 0L ||
    self.max_values_per_batch < 0L {
    raise @arrow.Invalid("invalid IPC read limits")
  }
}

///|
fn check_version(version : Int64) -> Unit raise @arrow.ArrowError {
  if version != 3L && version != 4L {
    raise @arrow.Unsupported("IPC metadata version")
  }
}

///|
fn metadata(
  table : Table,
  key : Int32,
  limit : Int32,
) -> ReadOnlyArray[@arrow.KeyValue] raise @arrow.ArrowError {
  let vector = table.vector(key, 4, limit)
  ReadOnlyArray::makei(vector.count, index => {
    let entry = vector.table(index)
    guard entry.string(0) is Some(key) else {
      raise @arrow.Invalid("missing metadata key")
    }
    @arrow.KeyValue::{ key, value: entry.string(1), }
  })
}

///|
#derive(Eq)
priv struct IpcField {
  field : @arrow.Field
  children : ReadOnlyArray[IpcField]
  dictionary_id : Int64?
}

///|
priv struct IpcSchema {
  schema : @arrow.Schema
  fields : ReadOnlyArray[IpcField]
  dictionaries : Map[Int64, IpcField]
  nested_dictionary_ids : Set[Int64]
}

///|
priv struct SchemaDecoder {
  limits : ReadLimits
  dictionaries : Map[Int64, IpcField]
  nested_dictionary_ids : Set[Int64]
  mut fields_left : Int32
}

///|
fn integer_kind(table : Table) -> @arrow.IntegerType raise @arrow.ArrowError {
  match (table.number(0, 4, 0L), table.flag(1)) {
    (8L, true) => Int8
    (16L, true) => Int16
    (32L, true) => Int32
    (64L, true) => Int64
    (8L, false) => UInt8
    (16L, false) => UInt16
    (32L, false) => UInt32
    (64L, false) => UInt64
    _ => raise @arrow.Unsupported("IPC integer width")
  }
}

///|
fn time_unit(code : Int64) -> @arrow.TimeUnit raise @arrow.ArrowError {
  match code {
    0L => Second
    1L => Millisecond
    2L => Microsecond
    3L => Nanosecond
    _ => raise @arrow.Unsupported("IPC temporal unit")
  }
}

///|
fn child_field(
  fields : ReadOnlyArray[@arrow.Field],
  index : Int32,
) -> @arrow.Field raise @arrow.ArrowError {
  guard fields.get(index) is Some(field) else {
    raise @arrow.Invalid("missing IPC child field")
  }
  field
}

///|
fn field_type(
  tag : Int64,
  table : Table,
  fields : ReadOnlyArray[@arrow.Field],
  limit : Int32,
) -> @arrow.DataType raise @arrow.ArrowError {
  let kind : @arrow.DataType = match tag {
    1L => Null
    2L => Integer(integer_kind(table))
    3L =>
      FloatingPoint(
        match table.number(0, 2, 0L) {
          0L => Half
          1L => Single
          2L => Double
          _ => raise @arrow.Unsupported("IPC floating-point precision")
        },
      )
    4L => Binary
    5L => Utf8
    6L => Boolean
    7L => {
      let width : @arrow.DecimalWidth = match table.number(2, 4, 128L) {
        32L => Decimal32
        64L => Decimal64
        128L => Decimal128
        256L => Decimal256
        _ => raise @arrow.Unsupported("IPC decimal width")
      }
      Decimal(
        width,
        table.number(0, 4, 0L).to_int(),
        table.number(1, 4, 0L).to_int(),
      )
    }
    8L =>
      match table.number(0, 2, 1L) {
        0L => Date32
        1L => Date64
        _ => raise @arrow.Unsupported("IPC date unit")
      }
    9L => {
      let unit = time_unit(table.number(0, 2, 1L))
      match table.number(1, 4, 32L) {
        32L => Time32(unit)
        64L => Time64(unit)
        _ => raise @arrow.Unsupported("IPC time width")
      }
    }
    10L => {
      let timezone = match table.text(1) {
        Some("") => None
        other => other
      }
      Timestamp(time_unit(table.number(0, 2, 0L)), timezone)
    }
    11L =>
      Interval(
        match table.number(0, 2, 0L) {
          0L => YearMonth
          1L => DayTime
          2L => MonthDayNano
          _ => raise @arrow.Unsupported("IPC interval unit")
        },
      )
    12L => List(child_field(fields, 0))
    13L => Struct(fields)
    14L => {
      let mode : @arrow.UnionMode = match table.number(0, 2, 0L) {
        0L => Sparse
        1L => Dense
        _ => raise @arrow.Unsupported("IPC union mode")
      }
      let entries = table.vector(1, 4, limit)
      let codes = if table.reference(1) is None {
        ReadOnlyArray::makei(fields.length(), index => index)
      } else {
        ReadOnlyArray::makei(entries.count, index => {
          signed(entries.data, entries.position(index), 4).to_int()
        })
      }
      Union(mode, codes, fields)
    }
    15L => FixedSizeBinary(table.number(0, 4, 0L).to_int())
    16L =>
      FixedSizeList(child_field(fields, 0), table.number(0, 4, 0L).to_int())
    17L => Map(child_field(fields, 0), table.flag(0))
    18L => Duration(time_unit(table.number(0, 2, 1L)))
    19L => LargeBinary
    20L => LargeUtf8
    21L => LargeList(child_field(fields, 0))
    22L => RunEndEncoded(child_field(fields, 0), child_field(fields, 1))
    23L => BinaryView
    24L => Utf8View
    25L => ListView(child_field(fields, 0))
    26L => LargeListView(child_field(fields, 0))
    _ => raise @arrow.Unsupported("IPC field type tag")
  }
  if kind.children().length() != fields.length() {
    raise @arrow.Invalid("IPC field has unexpected child fields")
  }
  kind
}

///|
fn SchemaDecoder::field(
  self : SchemaDecoder,
  table : Table,
  depth : Int32,
  in_dictionary : Bool,
) -> IpcField raise @arrow.ArrowError {
  if depth >= self.limits.max_depth || self.fields_left == 0 {
    raise @arrow.LimitExceeded("IPC schema field or depth limit")
  }
  self.fields_left -= 1
  let dictionary = table.sub(4)
  if in_dictionary && dictionary is Some(_) {
    raise @arrow.Unsupported("nested dictionary encoding")
  }
  let vector = table.vector(5, 4, self.limits.max_fields)
  let children = ReadOnlyArray::makei(vector.count, index => {
    self.field(
      vector.table(index),
      depth + 1,
      in_dictionary || dictionary is Some(_),
    )
  })
  let kind = field_type(
    table.number(2, 1, 0L),
    table.required_table(3),
    children.map(child => child.field),
    self.limits.max_fields,
  )
  let name = table.text(0).unwrap_or("")
  let nullable = table.flag(1)
  let metadata = metadata(table, 6, self.limits.max_fields)
  match dictionary {
    None =>
      {
        field: @arrow.Field::new(name, kind, nullable~, metadata~),
        children,
        dictionary_id: None,
      }
    Some(encoding) => {
      if encoding.number(3, 2, 0L) != 0L {
        raise @arrow.Unsupported("IPC dictionary kind")
      }
      let index = match encoding.sub(1) {
        None => @arrow.Int32
        Some(spec) => integer_kind(spec)
      }
      let id = encoding.number(0, 8, 0L)
      if depth != 0 {
        self.nested_dictionary_ids.insert(id)
      }
      if self.dictionaries.get(id) is Some(existing) {
        if existing.field.data_type != kind {
          raise @arrow.Invalid("inconsistent dictionary value types")
        }
      } else {
        self.dictionaries.set(id, {
          field: @arrow.Field::new(name, kind),
          children,
          dictionary_id: None,
        })
      }
      let field = @arrow.Field::new(
        name,
        Dictionary(index, kind, encoding.flag(2)),
        nullable~,
        metadata~,
      )
      { field, children: [], dictionary_id: Some(id), }
    }
  }
}

///|
fn schema_from_table(
  table : Table,
  limits : ReadLimits,
) -> IpcSchema raise @arrow.ArrowError {
  if table.number(0, 2, 0L) != 0L {
    raise @arrow.Unsupported("IPC non-little-endian schema")
  }
  let features = table.vector(3, 8, limits.max_fields)
  for index in 0..<features.count {
    match signed(features.data, features.position(index), 8) {
      0L | 1L | 2L => ()
      _ => raise @arrow.Unsupported("IPC schema feature")
    }
  }
  let decoder = {
    limits,
    dictionaries: Map([]),
    nested_dictionary_ids: Set([]),
    fields_left: limits.max_fields,
  }
  let fields = table.vector(1, 4, limits.max_fields)
  let fields = ReadOnlyArray::makei(fields.count, index => {
    decoder.field(fields.table(index), 0, false)
  })
  let schema = @arrow.Schema::new(
    fields.map(field => field.field),
    metadata=metadata(table, 2, limits.max_fields),
  )
  {
    schema,
    fields,
    dictionaries: decoder.dictionaries,
    nested_dictionary_ids: decoder.nested_dictionary_ids,
  }
}
