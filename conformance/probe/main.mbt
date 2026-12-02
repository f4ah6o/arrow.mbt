///|
fn decode(
  data : Bytes,
  format : String,
) -> @arrow.IpcData raise @arrow.ArrowError {
  if format == "file" {
    @arrow.read_file(data)
  } else {
    @arrow.read_stream(data)
  }
}

///|
fn batch_json(batch : @arrow.RecordBatch) -> Json raise @arrow.ArrowError {
  let columns = []
  for column in batch.columns {
    let values = []
    for row in 0..<batch.num_rows {
      values.push(value_json(column.get(row)))
    }
    columns.push(Json::array(values))
  }
  {
    "rows": Json::number(batch.num_rows.to_double()),
    "columns": Json::array(columns),
  }
}

///|
fn operation(
  ipc : @arrow.IpcData,
  mode : String,
  format : String,
) -> Json raise @arrow.ArrowError {
  match mode {
    "regression" => {
      for batch in ipc.batches {
        batch.validate()
      }
      { "kind": "ok" }
    }
    "write" => {
      let output = if format == "file" {
        @arrow.write_file(ipc.schema, ipc.batches)
      } else {
        @arrow.write_stream(ipc.schema, ipc.batches)
      }
      { "kind": "ok", "hex": Json::string(@hex.encode(output[:])) }
    }
    "read" => {
      let batches = []
      for batch in ipc.batches {
        batch.validate()
        batches.push(batch_json(batch))
      }
      {
        "kind": "ok",
        "data": {
          "schema": {
            "fields": Json::array(ipc.schema.fields.map(field_json)),
            "metadata": metadata_json(ipc.schema.metadata),
          },
          "batches": Json::array(batches),
        },
      }
    }
    _ => abort("unknown operation")
  }
}

///|
fn arrow_error(error : @arrow.ArrowError, stage : String) -> Json {
  let (kind, reason) = match error {
    Invalid(reason) => ("invalid", reason)
    Unsupported(reason) => ("unsupported", reason)
    LimitExceeded(reason) => ("limit", reason)
  }
  {
    "kind": Json::string(kind),
    "stage": Json::string(stage),
    "reason": Json::string(reason),
  }
}

///|
fn run(bytes : Bytes, mode : String, format : String) -> Json {
  try decode(bytes, format) catch {
    error => arrow_error(error, "decode")
  } noraise {
    ipc =>
      try operation(ipc, mode, format) catch {
        error => arrow_error(error, mode)
      } noraise {
        output => output
      }
  }
}

///|
fn main {
  let args = @env.args()
  let start = match args[1] {
    "health" | "read" | "write" | "regression" => 1
    _ => 2
  }
  let mode = args[start]
  let output : Json = if mode == "health" {
    { "kind": "ok", "protocol": 1 }
  } else {
    let format = args[start + 1]
    let bytes = []
    for i in (start + 2)..<args.length() {
      let chunk = @hex.decode(args[i][:]) catch {
        _ => abort("invalid transport hex")
      }
      for byte in chunk {
        bytes.push(byte)
      }
    }
    run(Bytes::from_array(bytes[:]), mode, format)
  }
  println(output.stringify())
}
