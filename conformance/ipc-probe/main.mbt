///|
fn check_shared(
  input : Bytes,
  column : @arrow.ArrayData,
  merged_dictionaries~ : Bool,
) -> Unit {
  for buffer in column.buffers {
    if !physical_equal(input, buffer.as_bytes_view().data()) {
      abort("IPC value buffer copied")
    }
  }
  if column.validity is Some(bitmap) {
    if !physical_equal(input, bitmap.buffer().as_bytes_view().data()) {
      abort("IPC validity buffer copied")
    }
  }
  for child in column.children {
    check_shared(input, child, merged_dictionaries~)
  }
  if !merged_dictionaries && column.dictionary is Some(dictionary) {
    check_shared(input, dictionary, merged_dictionaries=false)
  }
}

///|
fn reader_value(column : @arrow.ArrayData, index : Int64) -> Json raise {
  if column.is_physically_null(index) {
    return Json::null()
  }
  match column.data_type {
    Interval(YearMonth) => {
      let value = @arrow.TemporalArray::new(column).get(index)
      guard value is Some(Ticks(ticks)) else {
        abort("expected month interval")
      }
      [ticks.to_double()]
    }
    // Compare the on-wire value even for the pinned legacy Decimal inputs.
    Decimal(width, _, _) => {
      let width = match width {
        Decimal32 => 4
        Decimal64 => 8
        Decimal128 => 16
        Decimal256 => 32
      }
      let start = ((column.offset + index) * width.to_int64()).to_int()
      let buffer = column.buffers[0]
      let high = buffer.get(start + width - 1).unwrap().to_int()
      let mut number = BigInt::from_int(
        if high >= 128 {
          high - 256
        } else {
          high
        },
      )
      for byte = width - 2; byte >= 0; byte = byte - 1 {
        number = number
          .shl(8)
          .add(BigInt::from_int(buffer.get(start + byte).unwrap().to_int()))
      }
      Json::string(number.to_string())
    }
    // For legacy Date64/Time fixtures the reference compares stored integers.
    Date64 | Time32(_) | Time64(_) => {
      let width = if column.data_type is Time32(_) { 4 } else { 8 }
      let start = ((column.offset + index) * width.to_int64()).to_int()
      let mut ticks = 0L
      for i in 0..<width {
        ticks = ticks |
          (
            column.buffers[0].get(start + i).unwrap().to_int().to_int64() <<
            (i * 8)
          )
      }
      if width == 4 {
        ticks = ticks.to_int().to_int64()
      }
      Json::string(ticks.to_string())
    }
    _ if nested_kind(column) =>
      match @arrow.NestedArray::new(column).get(index) {
        None => Json::null()
        Some(Elements(items)) => column_json(items)
        Some(Fields(fields)) => {
          let values = []
          for child in fields {
            values.push(reader_value(child, 0L))
          }
          Json::array(values)
        }
        Some(Selected(variant, child)) => {
          guard column.data_type is Union(_, codes, _) else {
            abort("expected union type codes")
          }
          [Json::number(codes[variant].to_double()), reader_value(child, 0L)]
        }
        Some(Value(child)) => reader_value(child, 0L)
      }
    _ => canonical(scalar(column, index))
  }
}

///|
fn column_json(column : @arrow.ArrayData) -> Json raise {
  let values = []
  for i in 0L..<column.length {
    values.push(reader_value(column, i))
  }
  Json::array(values)
}

///|
fn project(
  schema : @arrow.Schema,
  record_batches : ReadOnlyArray[@arrow.RecordBatch],
) -> Json raise {
  let batches : Array[Json] = []
  for batch in record_batches {
    let columns = []
    for column in batch.columns {
      columns.push(column_json(column))
    }
    batches.push({
      "rows": Json::number(batch.num_rows.to_double()),
      "columns": Json::array(columns),
    })
  }
  {
    "kind": "ok",
    "data": {
      "schema": {
        "fields": fields_json(schema.fields),
        "metadata": metadata(schema.metadata),
      },
      "batches": Json::array(batches),
    },
  }
}

///|
fn dictionary_snapshot(column : @arrow.ArrayData) -> Json raise {
  if column.data_type is Dictionary(index, _, _) {
    let values = column.dictionary.unwrap()
    let indices = @arrow.ArrayData::new(
      Integer(index),
      column.length,
      offset=column.offset,
      buffers=column.buffers,
      validity?=column.validity,
    )
    {
      "type": kind_json(column.data_type),
      "index_type": kind_json(indices.data_type),
      "indices": column_json(indices),
      "value_type": kind_json(values.data_type),
      "values": column_json(values),
    }
  } else {
    let children = []
    for child in column.children {
      children.push(dictionary_snapshot(child))
    }
    Json::array(children)
  }
}

///|
fn project_dictionaries(
  record_batches : ReadOnlyArray[@arrow.RecordBatch],
) -> Json raise {
  let batches = []
  // Observe all batches after reading the whole stream, including older snapshots.
  for batch in record_batches {
    let columns = []
    for column in batch.columns {
      columns.push(dictionary_snapshot(column))
    }
    batches.push(Json::array(columns))
  }
  Json::array(batches)
}

///|
fn error_json(error : @arrow.ArrowError, stage : String) -> Json {
  let (kind, message) = match error {
    Invalid(message) => ("invalid", message)
    Unsupported(message) => ("unsupported", message)
    LimitExceeded(message) => ("limit", message)
  }
  {
    "kind": Json::string(kind),
    "stage": Json::string(stage),
    "reason": Json::string(message),
  }
}

///|
fn run(input : Bytes, format : String, mode : String) -> Json {
  let decoded = Ok(
    if mode == "read-dictionaries" && format == "file-indexed" {
      read_indexed_dictionaries(input)
    } else {
      let data = if format == "file" {
        @ipc.read_file(input)
      } else {
        @ipc.read_stream(input)
      }
      (data.schema, data.batches)
    },
  ) catch {
    error => Err(error)
  }
  match decoded {
    Err(error) => error_json(error, "decode")
    Ok((schema, batches)) => {
      // Delta merges allocate dictionary values. Other uncompressed buffers
      // must still reference the input.
      let compressed = mode == "read-lz4" || mode == "read-zstd"
      let dictionaries = mode == "read-dictionaries"
      if !compressed {
        for batch in batches {
          for column in batch.columns {
            check_shared(input, column, merged_dictionaries=dictionaries)
          }
        }
      }
      try {
        if mode == "regression" || compressed || dictionaries {
          for batch in batches {
            batch.validate_full()
          }
        }
        if mode == "regression" {
          { "kind": "ok" }
        } else if dictionaries {
          let result = project(schema, batches).as_object().unwrap()
          result.set("dictionaries", project_dictionaries(batches))
          Json::object(result)
        } else {
          project(schema, batches)
        }
      } catch {
        error =>
          match error {
            @arrow.Invalid(_)
            | @arrow.Unsupported(_)
            | @arrow.LimitExceeded(_) =>
              // Validation errors after a successful decode are reported separately.
              {
                "kind": "invalid",
                "stage": Json::string(mode),
                "reason": Json::string(error.to_string()),
              }
            _ => abort(error.to_string())
          }
      }
    }
  }
}

///|
fn read_indexed_dictionaries(
  input : Bytes,
) -> (@arrow.Schema, ReadOnlyArray[@arrow.RecordBatch]) raise @arrow.ArrowError {
  let reader = @ipc.FileReader::new(@arrow.Buffer::new(input).view())
  let count = reader.num_batches()
  let batches = []
  for i in 0..<count {
    batches.push(reader.get_batch(count - i - 1))
  }
  if count > 0 {
    batches.push(reader.get_batch(count - 1))
    batches.push(reader.get_batch(0))
  }
  (reader.schema, ReadOnlyArray::from_array(batches[:]))
}

///|
fn main {
  let args = @env.args()
  let start = if args[1] == "health" ||
    args[1] == "read" ||
    args[1] == "read-lz4" ||
    args[1] == "read-zstd" ||
    args[1] == "read-dictionaries" ||
    args[1] == "write" ||
    args[1] == "roundtrip" ||
    args[1] == "regression" {
    1
  } else {
    2
  }
  let mode = args[start]
  let result : Json = if mode == "health" {
    { "kind": "ok", "protocol": 1 }
  } else if mode == "write" {
    writer_response(args[start + 1])
  } else {
    let bytes = []
    for index in (start + 2)..<args.length() {
      let chunk = @hex.decode(args[index][:]) catch {
        _ => abort("invalid transport hex")
      }
      for byte in chunk {
        bytes.push(byte)
      }
    }
    let input = Bytes::from_array(bytes[:])
    let format = args[start + 1]
    if mode == "roundtrip" {
      roundtrip_response(input, format)
    } else {
      run(input, format, mode)
    }
  }
  println(result.stringify())
}
