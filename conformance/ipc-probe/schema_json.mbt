///|
fn unit(unit : @arrow.TimeUnit) -> String {
  match unit {
    Second => "s"
    Millisecond => "ms"
    Microsecond => "us"
    Nanosecond => "ns"
  }
}

///|
fn metadata(entries : ReadOnlyArray[@arrow.KeyValue]) -> Json {
  let values : Array[Json] = []
  for entry in entries {
    values.push([
      Json::string(@hex.encode(entry.key[:])),
      match entry.value {
        Some(bytes) => Json::string(@hex.encode(bytes[:]))
        None => Json::null()
      },
    ])
  }
  Json::array(values)
}

///|
fn kind_json(kind : @arrow.DataType) -> Json {
  match kind {
    Null => "null"
    Boolean => "bool"
    Integer(Int8) => "int8"
    Integer(Int16) => "int16"
    Integer(Int32) => "int32"
    Integer(Int64) => "int64"
    Integer(UInt8) => "uint8"
    Integer(UInt16) => "uint16"
    Integer(UInt32) => "uint32"
    Integer(UInt64) => "uint64"
    FloatingPoint(Half) => "halffloat"
    FloatingPoint(Single) => "float"
    FloatingPoint(Double) => "double"
    Decimal(width, precision, scale) => {
      let width = match width {
        Decimal32 => 32.0
        Decimal64 => 64.0
        Decimal128 => 128.0
        Decimal256 => 256.0
      }
      ["decimal", width, precision.to_double(), scale.to_double()]
    }
    Date32 => "date32[day]"
    Date64 => "date64[ms]"
    Time32(time) => Json::string("time32[" + unit(time) + "]")
    Time64(time) => Json::string("time64[" + unit(time) + "]")
    Timestamp(time, zone) =>
      [
        "timestamp",
        Json::string(unit(time)),
        match zone {
          Some(zone) => Json::string(zone)
          None => Json::null()
        },
      ]
    Duration(time) => ["duration", Json::string(unit(time))]
    Interval(YearMonth) => "month_interval"
    Interval(DayTime) => "day_time_interval"
    Interval(MonthDayNano) => "month_day_nano_interval"
    Binary => "binary"
    LargeBinary => "large_binary"
    BinaryView => "binary_view"
    Utf8 => "string"
    LargeUtf8 => "large_string"
    Utf8View => "string_view"
    FixedSizeBinary(width) => ["fixed_size_binary", width.to_double()]
    List(_) => "list"
    LargeList(_) => "large_list"
    FixedSizeList(_, size) => ["fixed_size_list", size.to_double()]
    ListView(_) => "list_view"
    LargeListView(_) => "large_list_view"
    Struct(_) => "struct"
    Map(_, sorted) => ["map", Json::boolean(sorted)]
    Union(mode, codes, _) => {
      let codes_json = []
      for code in codes {
        codes_json.push(Json::number(code.to_double()))
      }
      [
        "union",
        if mode == Dense {
          "dense"
        } else {
          "sparse"
        },
        Json::array(codes_json),
      ]
    }
    Dictionary(index, value, ordered) =>
      [
        "dictionary",
        kind_json(Integer(index)),
        kind_json(value),
        Json::boolean(ordered),
      ]
    RunEndEncoded(_, _) => "run_end_encoded"
  }
}

///|
fn fields_json(fields : ReadOnlyArray[@arrow.Field]) -> Json {
  let values : Array[Json] = []
  for field in fields {
    let children = match field.data_type {
      Dictionary(_, kind, _) => kind.children()
      kind => kind.children()
    }
    values.push({
      "name": Json::string(field.name),
      "type": kind_json(field.data_type),
      "nullable": Json::boolean(field.nullable),
      "metadata": metadata(field.metadata),
      "children": fields_json(children),
    })
  }
  Json::array(values)
}
