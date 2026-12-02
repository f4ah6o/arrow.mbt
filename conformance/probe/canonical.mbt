///|
fn unit_name(unit : @arrow.TimeUnit) -> String {
  match unit {
    Second => "s"
    Millisecond => "ms"
    Microsecond => "us"
    Nanosecond => "ns"
  }
}

///|
fn data_type_json(data_type : @arrow.DataType) -> Json {
  match data_type {
    Null => Json::string("null")
    Boolean => Json::string("bool")
    Int8 => Json::string("int8")
    Int16 => Json::string("int16")
    Int32 => Json::string("int32")
    Int64 => Json::string("int64")
    UInt8 => Json::string("uint8")
    UInt16 => Json::string("uint16")
    UInt32 => Json::string("uint32")
    UInt64 => Json::string("uint64")
    Float32 => Json::string("float")
    Float64 => Json::string("double")
    Date32 => Json::string("date32[day]")
    Date64 => Json::string("date64[ms]")
    List => Json::string("list")
    LargeList => Json::string("large_list")
    Struct => Json::string("struct")
    Utf8 => Json::string("string")
    Binary => Json::string("binary")
    LargeUtf8 => Json::string("large_string")
    LargeBinary => Json::string("large_binary")
    Timestamp(unit, tz) =>
      ["timestamp", Json::string(unit_name(unit)), optional_string(tz)]
    Duration(unit) => ["duration", Json::string(unit_name(unit))]
    FixedSizeList(size) => ["fixed_size_list", Json::number(size.to_double())]
    FixedSizeBinary(size) =>
      ["fixed_size_binary", Json::number(size.to_double())]
    Map(sorted) => ["map", Json::boolean(sorted)]
    Dictionary(_, value_type, ordered) =>
      [
        "dictionary",
        "int32",
        data_type_json(value_type),
        Json::boolean(ordered),
      ]
  }
}

///|
fn metadata_json(metadata : Array[@arrow.KeyValue]) -> Json {
  Json::array(
    metadata.map(entry => {
      [
        Json::string(utf8_hex(entry.key)),
        optional_string(entry.value.map(value => utf8_hex(value))),
      ]
    }),
  )
}

///|
fn field_json(field : @arrow.Field) -> Json {
  {
    "name": Json::string(field.name),
    "type": data_type_json(field.data_type),
    "nullable": Json::boolean(field.nullable),
    "metadata": metadata_json(field.metadata),
    "children": Json::array(field.children.map(field_json)),
  }
}

///|
fn value_json(value : @arrow.Value?) -> Json {
  match value {
    None => Json::null()
    Some(BooleanValue(x)) => Json::boolean(x)
    Some(Int8Value(x))
    | Some(Int16Value(x))
    | Some(Int32Value(x))
    | Some(Date32Value(x))
    | Some(UInt8Value(x))
    | Some(UInt16Value(x)) => Json::string(x.to_string())
    Some(Int64Value(x))
    | Some(Date64Value(x))
    | Some(TimestampValue(x))
    | Some(DurationValue(x)) => Json::string(x.to_string())
    Some(UInt32Value(x)) => Json::string(x.to_string())
    Some(UInt64Value(x)) => Json::string(x.to_string())
    Some(Float32Value(x)) =>
      Json::string(
        if x.is_nan() {
          "nan"
        } else {
          x.reinterpret_as_uint().to_string()
        },
      )
    Some(Float64Value(x)) =>
      Json::string(
        if x.is_nan() {
          "nan"
        } else {
          x.reinterpret_as_uint64().to_string()
        },
      )
    Some(Utf8Value(x)) | Some(LargeUtf8Value(x)) => Json::string(x)
    Some(BinaryValue(x))
    | Some(LargeBinaryValue(x))
    | Some(FixedBinaryValue(x)) => Json::string(@hex.encode(x[:]))
    Some(ListValue(x))
    | Some(LargeListValue(x))
    | Some(FixedListValue(x))
    | Some(StructValue(x)) => Json::array(x.map(value_json))
    Some(MapValue(x)) =>
      Json::array(x.map(pair => [value_json(Some(pair.0)), value_json(pair.1)]))
  }
}

///|
fn optional_string(value : String?) -> Json {
  match value {
    Some(text) => Json::string(text)
    None => Json::null()
  }
}

///|
fn utf8_hex(value : String) -> String {
  let bytes = @utf8.encode(value[:])
  @hex.encode(bytes[:])
}
