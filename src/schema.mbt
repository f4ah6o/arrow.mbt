///|
#derive(Eq, Debug)
pub(all) enum IntegerType {
  Int8
  Int16
  Int32
  Int64
  UInt8
  UInt16
  UInt32
  UInt64
}

///|
fn IntegerType::width(self : IntegerType) -> Int32 {
  match self {
    Int8 | UInt8 => 1
    Int16 | UInt16 => 2
    Int32 | UInt32 => 4
    Int64 | UInt64 => 8
  }
}

///|
fn IntegerType::is_signed(self : IntegerType) -> Bool {
  match self {
    Int8 | Int16 | Int32 | Int64 => true
    _ => false
  }
}

///|
#derive(Eq, Debug)
pub(all) enum FloatPrecision {
  Half
  Single
  Double
}

///|
#derive(Eq, Debug)
pub(all) enum DecimalWidth {
  Decimal32
  Decimal64
  Decimal128
  Decimal256
}

///|
fn DecimalWidth::max_precision(self : DecimalWidth) -> Int32 {
  match self {
    Decimal32 => 9
    Decimal64 => 18
    Decimal128 => 38
    Decimal256 => 76
  }
}

///|
#derive(Eq, Debug)
pub(all) enum TimeUnit {
  Second
  Millisecond
  Microsecond
  Nanosecond
}

///|
#derive(Eq, Debug)
pub(all) enum IntervalUnit {
  YearMonth
  DayTime
  MonthDayNano
}

///|
#derive(Eq, Debug)
pub(all) enum UnionMode {
  Sparse
  Dense
}

///|
/// Arrow logical types. Nested types carry their ordered child fields.
#derive(Eq, Debug)
pub(all) enum DataType {
  Null
  Boolean
  Integer(IntegerType)
  FloatingPoint(FloatPrecision)
  Decimal(DecimalWidth, Int32, Int32) // width, precision, scale
  Date32
  Date64
  Time32(TimeUnit)
  Time64(TimeUnit)
  Timestamp(TimeUnit, String?)
  Duration(TimeUnit)
  Interval(IntervalUnit)
  Binary
  LargeBinary
  BinaryView
  Utf8
  LargeUtf8
  Utf8View
  FixedSizeBinary(Int32)
  List(Field)
  LargeList(Field)
  ListView(Field)
  LargeListView(Field)
  FixedSizeList(Field, Int32)
  Struct(ReadOnlyArray[Field])
  Map(Field, Bool) // entries field, keys_sorted
  Union(UnionMode, ReadOnlyArray[Int32], ReadOnlyArray[Field])
  Dictionary(IntegerType, DataType, Bool) // index type, value type, ordered
  RunEndEncoded(Field, Field)
}

///|
/// Constructs a run-end encoded type with the standard child names. The
/// supplied value field retains its type, nullability and metadata.
pub fn DataType::run_end_encoded(
  run_end_type : IntegerType,
  values : Field,
) -> DataType raise ArrowError {
  let ends = Field::new("run_ends", Integer(run_end_type), nullable=false)
  let data_type = RunEndEncoded(ends, { ..values, name: "values", })
  data_type.validate()
  data_type
}

///|
pub fn DataType::children(self : DataType) -> ReadOnlyArray[Field] {
  match self {
    List(field)
    | LargeList(field)
    | ListView(field)
    | LargeListView(field)
    | FixedSizeList(field, _)
    | Map(field, _) => [field]
    Struct(fields) | Union(_, _, fields) => fields
    RunEndEncoded(ends, values) => [ends, values]
    _ => []
  }
}

///|
pub fn DataType::validate(self : DataType) -> Unit raise ArrowError {
  match self {
    Decimal(width, precision, _) =>
      if precision < 1 || precision > width.max_precision() {
        raise Invalid("invalid decimal precision for the given width")
      }
    Time32(Second | Millisecond) | Time64(Microsecond | Nanosecond) => ()
    Time32(_) | Time64(_) =>
      raise Invalid("time unit does not match integer width")
    FixedSizeBinary(width) | FixedSizeList(_, width) =>
      if width < 0 {
        raise Invalid("negative fixed size")
      }
    Map(entries, _) =>
      match entries.data_type {
        Struct(fields) if fields.length() == 2 &&
          !entries.nullable &&
          !fields[0].nullable => ()
        _ => raise Invalid("map requires non-null entries and keys")
      }
    Union(_, codes, fields) => {
      if codes.length() != fields.length() {
        raise Invalid("union type code count differs from child count")
      }
      let seen = FixedArray::make(128, false)
      for code in codes {
        if code < 0 || code >= seen.length() || seen[code] {
          raise Invalid("union type codes must be unique and in [0, 127]")
        }
        seen[code] = true
      }
    }
    RunEndEncoded(ends, _) =>
      match ends.data_type {
        Integer(Int16 | Int32 | Int64) if !ends.nullable => ()
        _ =>
          raise Invalid(
            "run ends require a non-null signed 16, 32, or 64-bit integer field",
          )
      }
    Dictionary(_, values, _) => values.validate()
    _ => ()
  }
}

///|
/// Metadata is an ordered vector. Values are byte strings, and absence is
/// distinct from an empty value.
#derive(Eq, Debug)
pub(all) struct KeyValue {
  key : Bytes
  value : Bytes?
}

///|
#derive(Eq, Debug)
pub struct Field {
  name : String
  data_type : DataType
  nullable : Bool
  metadata : ReadOnlyArray[KeyValue]
}

///|
pub fn Field::new(
  name : String,
  data_type : DataType,
  nullable~ : Bool = true,
  metadata~ : ReadOnlyArray[KeyValue] = [],
) -> Field raise ArrowError {
  data_type.validate()
  { name, data_type, nullable, metadata, }
}

///|
#derive(Eq, Debug)
pub struct Schema {
  fields : ReadOnlyArray[Field]
  metadata : ReadOnlyArray[KeyValue]
}

///|
pub fn Schema::new(
  fields : ReadOnlyArray[Field],
  metadata~ : ReadOnlyArray[KeyValue] = [],
) -> Schema {
  { fields, metadata, }
}
