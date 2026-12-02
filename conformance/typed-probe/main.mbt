///|
fn field(json : Json, key : String) -> Json {
  json.value(key).unwrap()
}

///|
fn text(json : Json, key : String) -> String {
  field(json, key).as_string().unwrap()
}

///|
fn integer(json : Json, key : String) -> Int64 {
  field(json, key).as_number().unwrap().to_int64()
}

///|
fn data_type(kind : String) -> @arrow.DataType raise @arrow.ArrowError {
  match kind {
    "null" => Null
    "bool" => Boolean
    "i8" => Integer(Int8)
    "i64" => Integer(Int64)
    "u64" => Integer(UInt64)
    "f16" => FloatingPoint(Half)
    "f32" => FloatingPoint(Single)
    "f64" => FloatingPoint(Double)
    "binary" => Binary
    "large_binary" => LargeBinary
    "binary_view" => BinaryView
    "fixed_binary" => FixedSizeBinary(3)
    "string" => Utf8
    "large_string" => LargeUtf8
    "string_view" => Utf8View
    "d32" => Decimal(Decimal32, 9, 2)
    "d64" => Decimal(Decimal64, 18, 3)
    "d128" => Decimal(Decimal128, 38, 4)
    "d256" => Decimal(Decimal256, 60, 10)
    "date32" => Date32
    "date64" => Date64
    "time32" => Time32(Millisecond)
    "time64" => Time64(Nanosecond)
    "timestamp" => Timestamp(Nanosecond, Some("UTC"))
    "duration" => Duration(Microsecond)
    "interval" => Interval(MonthDayNano)
    "list_i8" => List(@arrow.Field::new("item", Integer(Int8)))
    _ => raise @arrow.Unsupported(kind)
  }
}

///|
fn read_buffer(json : Json) -> @arrow.BufferView raise {
  @arrow.Buffer::new(@hex.decode(json.as_string().unwrap()[:])).view()
}

///|
fn read_array(json : Json) -> @arrow.ArrayData raise {
  let inputs = field(json, "buffers").as_array().unwrap()
  let offset = integer(json, "offset")
  let length = integer(json, "length")
  let validity = if inputs[0].as_null() is Some(_) {
    None
  } else {
    Some(@arrow.Bitmap::new(read_buffer(inputs[0]), offset + length))
  }
  let buffers = []
  for i in 1..<inputs.length() {
    buffers.push(read_buffer(inputs[i]))
  }
  let children = field(json, "children").as_array().unwrap().map(read_array)
  @arrow.ArrayData::new(
    data_type(text(json, "kind")),
    length,
    offset~,
    buffers=ReadOnlyArray::from_array(buffers[:]),
    children=ReadOnlyArray::from_array(children[:]),
    validity?,
  )
}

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
fn compare_column(data : @arrow.ArrayData) -> Json raise {
  let values = []
  if data.data_type is List(_) {
    let list = @arrow.NestedArray::new(data)
    for row in 0L..<data.length {
      let value = match list.get(row) {
        None => Json::null()
        Some(Elements(items)) => {
          let elements = []
          for item in 0L..<items.length {
            elements.push(canonical(scalar(items, item)))
          }
          Json::array(elements)
        }
        _ => abort("expected a list entry")
      }
      values.push(value)
    }
    return { "values": Json::array(values), "built": Json::null() }
  }
  let builder = @arrow.ArrayBuilder::new(data.data_type)
  for row in 0L..<data.length {
    let value = scalar(data, row)
    values.push(canonical(value))
    builder.append(value)
  }
  let output = builder.finish()
  let buffer_json = (buffer : @arrow.BufferView) => {
    Json::string(@hex.encode(buffer.as_bytes_view()))
  }
  let buffers = [
    match output.validity {
      Some(bits) => buffer_json(bits.buffer())
      None => Json::null()
    },
  ]
  for buffer in output.buffers {
    buffers.push(buffer_json(buffer))
  }
  { "values": Json::array(values), "built": Json::array(buffers) }
}

///|
fn compare(input : Json) -> Json raise {
  let inputs = field(input, "columns").as_array().unwrap()
  let fields = inputs.map(input => {
    @arrow.Field::new(text(input, "name"), data_type(text(input, "kind")))
  })
  let columns = inputs.map(read_array)
  let batch = @arrow.RecordBatch::new(
    @arrow.Schema::new(ReadOnlyArray::from_array(fields[:])),
    ReadOnlyArray::from_array(columns[:]),
  )
  let sliced = batch.slice(integer(input, "start"), integer(input, "take"))
  let results = []
  for column in sliced.columns {
    results.push(compare_column(column))
  }
  let names = []
  for field in sliced.schema.fields {
    names.push(Json::string(field.name))
  }
  {
    "rows": Json::number(sliced.num_rows.to_double()),
    "names": Json::array(names),
    "results": Json::array(results),
  }
}

///|
fn main {
  let args = @env.args()
  let output = compare(@json.parse(args[args.length() - 1])) catch {
    error => abort(error.to_string())
  }
  println(output.stringify())
}
