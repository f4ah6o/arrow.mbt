///|
fn scalar(
  data : @arrow.ArrayData,
  index : Int64,
) -> @arrow.Scalar? raise @arrow.ArrowError {
  match data.data_type {
    Null => None
    Boolean =>
      @arrow.PrimitiveArray::boolean(data)
      .get(index)
      .map(value => Boolean(value))
    Integer(UInt8 | UInt16 | UInt32 | UInt64) =>
      @arrow.PrimitiveArray::unsigned(data)
      .get(index)
      .map(value => Unsigned(value))
    Integer(_) =>
      @arrow.PrimitiveArray::signed(data).get(index).map(value => Signed(value))
    FloatingPoint(Half) =>
      @arrow.PrimitiveArray::float16_bits(data)
      .get(index)
      .map(value => Float16Bits(value))
    FloatingPoint(Single) =>
      @arrow.PrimitiveArray::float32(data)
      .get(index)
      .map(value => Float32(value))
    FloatingPoint(Double) =>
      @arrow.PrimitiveArray::float64(data)
      .get(index)
      .map(value => Float64(value))
    Utf8 | LargeUtf8 | Utf8View =>
      @arrow.StringArray::new(data).get(index).map(value => Text(value))
    Binary | LargeBinary | BinaryView | FixedSizeBinary(_) =>
      @arrow.BinaryArray::new(data)
      .get(index)
      .map(view => ByteString(view.as_bytes_view().to_owned()))
    Decimal(_, _, _) =>
      @arrow.DecimalArray::new(data)
      .get(index)
      .map(value => Decimal(value.unscaled))
    _ =>
      @arrow.TemporalArray::new(data).get(index).map(value => Temporal(value))
  }
}

///|
fn canonical(value : @arrow.Scalar?) -> Json {
  match value {
    None => Json::null()
    Some(Boolean(b)) => Json::boolean(b)
    Some(Signed(n)) => Json::string(n.to_string())
    Some(Unsigned(n)) => Json::string(n.to_string())
    Some(Float16Bits(n)) =>
      Json::string(
        if (n.to_int() & 0x7fff) > 0x7c00 {
          "nan"
        } else {
          n.to_string()
        },
      )
    Some(Float32(n)) =>
      Json::string(
        if n.is_nan() {
          "nan"
        } else {
          n.reinterpret_as_uint().to_string()
        },
      )
    Some(Float64(n)) =>
      Json::string(
        if n.is_nan() {
          "nan"
        } else {
          n.reinterpret_as_uint64().to_string()
        },
      )
    Some(Decimal(n)) => Json::string(n.to_string())
    Some(ByteString(bytes)) => Json::string(@hex.encode(bytes[:]))
    Some(Text(value)) => Json::string(value)
    Some(Temporal(Ticks(n))) => Json::string(n.to_string())
    Some(Temporal(DayTime(days, millis))) =>
      [days.to_double(), millis.to_double()]
    Some(Temporal(MonthDayNano(months, days, nanos))) =>
      [months.to_double(), days.to_double(), Json::string(nanos.to_string())]
  }
}

///|
fn nested_kind(data : @arrow.ArrayData) -> Bool {
  data.data_type
  is (List(_)
  | LargeList(_)
  | ListView(_)
  | LargeListView(_)
  | FixedSizeList(_, _)
  | Map(_, _)
  | Struct(_)
  | Dictionary(_, _, _)
  | RunEndEncoded(_, _)
  | Union(_, _, _))
}
