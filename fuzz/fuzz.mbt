///|
pub fn format_arrow_error(err : @arrow.ArrowError) -> String {
  match err {
    Invalid(msg) => "Invalid(\{msg})"
    Unsupported(msg) => "Unsupported(\{msg})"
    LimitExceeded(msg) => "LimitExceeded(\{msg})"
  }
}

///|
/// Conservative ReadLimits for fuzzing untrusted IPC bytes so malformed inputs
/// cannot trigger excessive allocations while still exercising all parser paths.
pub fn fuzz_read_limits() -> @ipc.ReadLimits {
  {
    max_metadata_bytes: 65536,
    max_body_bytes: 262144,
    max_messages: 32,
    max_fields: 64,
    max_depth: 16,
    max_rows: 4096L,
    max_values_per_batch: 16384L,
  }
}

///|
/// Builds a compact valid RecordBatch covering signed integers, UTF-8 strings,
/// and booleans with nulls to seed IPC stream/file fuzzing campaigns.
pub fn seed_scalar_batch() -> (@arrow.Schema, @arrow.RecordBatch) {
  let schema = try! @arrow.Schema::new([
    @arrow.Field::new("id", Integer(Int64)),
    @arrow.Field::new("name", Utf8),
    @arrow.Field::new("flag", Boolean),
  ])
  let id_builder = try! @arrow.ArrayBuilder::new(Integer(Int64))
  try! id_builder.append(Some(Signed(-42L)))
  try! id_builder.append(None)
  try! id_builder.append(Some(Signed(9001L)))
  let ids = try! id_builder.finish()

  let name_builder = try! @arrow.ArrayBuilder::new(Utf8)
  try! name_builder.append(Some(Text("arrow")))
  try! name_builder.append(Some(Text("")))
  try! name_builder.append(None)
  let names = try! name_builder.finish()

  let flag_builder = try! @arrow.ArrayBuilder::new(Boolean)
  try! flag_builder.append(Some(Boolean(true)))
  try! flag_builder.append(Some(Boolean(false)))
  try! flag_builder.append(None)
  let flags = try! flag_builder.finish()

  let batch = try! @arrow.RecordBatch::new(schema, [ids, names, flags])
  (schema, batch)
}

///|
/// Returns valid IPC Stream seeds (empty schema, scalar batch, and header-only
/// fragments) so the byte mutator reaches FlatBuffer metadata and body decoding.
pub fn ipc_stream_seeds() -> Array[Bytes] {
  let (schema, batch) = seed_scalar_batch()
  let empty_schema = @arrow.Schema::new([])
  [
    b"",
    b"\xff\xff\xff\xff\x00\x00\x00\x00",
    try! @ipc.write_stream(empty_schema, []),
    try! @ipc.write_stream(schema, [batch]),
  ]
}

///|
/// Returns valid IPC File seeds (uncompressed and LZ4-compressed) plus magic
/// header fragments to guide mutation into footer, dictionary, and codec paths.
pub fn ipc_file_seeds() -> Array[Bytes] {
  let (schema, batch) = seed_scalar_batch()
  let empty_schema = @arrow.Schema::new([])
  [
    b"",
    b"ARROW1\x00\x00ARROW1",
    try! @ipc.write_file(empty_schema, []),
    try! @ipc.write_file(schema, [batch]),
    try! @ipc.write_file_lz4(schema, [batch]),
  ]
}

///|
/// Feedback-guided IPC Stream target: untrusted bytes must either decode into
/// fully valid RecordBatches or raise a typed ArrowError without panicking.
pub fn fuzz_ipc_stream_target(input : Bytes) -> (@fuzz.FuzzVerdict, Array[Int]) {
  let features : Array[Int] = []
  if input.length() == 0 {
    features.push(1)
  } else if input.length() >= 4 &&
    input[0] == b'\xff' &&
    input[1] == b'\xff' &&
    input[2] == b'\xff' &&
    input[3] == b'\xff' {
    features.push(2)
  } else {
    features.push(3)
  }
  let limits = fuzz_read_limits()
  let result : Result[@ipc.IpcData, @arrow.ArrowError] = Ok(
    @ipc.read_stream(input, limits~),
  ) catch {
    err => Err(err)
  }
  match result {
    Ok(data) => {
      features.push(10 + data.batches.length().min(10))
      features.push(30 + data.schema.fields.length().min(10))
      for i = 0; i < data.batches.length(); i = i + 1 {
        let batch = data.batches[i]
        let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
          err => Err(err)
        }
        match valid {
          Ok(_) => ()
          Err(err) =>
            return (
              Fail(
                "decoded stream batch \{i} failed validate_full: \{format_arrow_error(err)}",
              ),
              features,
            )
        }
      }
      (Pass, features)
    }
    Err(Invalid(_)) => {
      features.push(100)
      (Pass, features)
    }
    Err(Unsupported(_)) => {
      features.push(101)
      (Pass, features)
    }
    Err(LimitExceeded(_)) => {
      features.push(102)
      (Pass, features)
    }
  }
}

///|
/// Feedback-guided IPC File target: untrusted bytes must either decode into
/// fully valid RecordBatches or raise a typed ArrowError without panicking.
pub fn fuzz_ipc_file_target(input : Bytes) -> (@fuzz.FuzzVerdict, Array[Int]) {
  let features : Array[Int] = []
  if input.length() >= 6 &&
    input[0] == b'A' &&
    input[1] == b'R' &&
    input[2] == b'R' &&
    input[3] == b'O' &&
    input[4] == b'W' &&
    input[5] == b'1' {
    features.push(1)
  } else {
    features.push(2)
  }
  let limits = fuzz_read_limits()
  let result : Result[@ipc.IpcData, @arrow.ArrowError] = Ok(
    @ipc.read_file(input, limits~),
  ) catch {
    err => Err(err)
  }
  match result {
    Ok(data) => {
      features.push(10 + data.batches.length().min(10))
      features.push(30 + data.schema.fields.length().min(10))
      for i = 0; i < data.batches.length(); i = i + 1 {
        let batch = data.batches[i]
        let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
          err => Err(err)
        }
        match valid {
          Ok(_) => ()
          Err(err) =>
            return (
              Fail(
                "decoded file batch \{i} failed validate_full: \{format_arrow_error(err)}",
              ),
              features,
            )
        }
      }
      (Pass, features)
    }
    Err(Invalid(_)) => {
      features.push(100)
      (Pass, features)
    }
    Err(Unsupported(_)) => {
      features.push(101)
      (Pass, features)
    }
    Err(LimitExceeded(_)) => {
      features.push(102)
      (Pass, features)
    }
  }
}

///|
/// Structured generator for random scalar RecordBatches (Int64, Utf8, Boolean)
/// with optional nulls, used to fuzz IPC Stream / File / LZ4 round-trips.
pub struct ScalarRow {
  id : Int64?
  label : String?
  flag : Bool?
}

///|
pub fn scalar_rows_gen() -> @gen.Gen[Array[ScalarRow]] {
  let row_gen = @gen.Gen::new(fn(u : @gen.Unstructured) -> ScalarRow {
    let id : Int64? = if u.next_bool() { Some(u.next_int64()) } else { None }
    let label : String? = if u.next_bool() {
      Some(u.next_ascii_string(max_len=24))
    } else {
      None
    }
    let flag : Bool? = if u.next_bool() { Some(u.next_bool()) } else { None }
    { id, label, flag }
  })
  @gen.array_of(row_gen, max_len=24)
}

///|
/// Verifies that a generated batch survives write_stream -> read_stream,
/// write_file -> read_file, and write_file_lz4 -> read_file with exact values.
pub fn verify_scalar_roundtrip(rows : Array[ScalarRow]) -> @fuzz.FuzzVerdict {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("id", Integer(Int64)),
    @arrow.Field::new("label", Utf8),
    @arrow.Field::new("flag", Boolean),
  ]) catch {
    err => return Fail("schema construction failed: \{format_arrow_error(err)}")
  }
  let id_builder = @arrow.ArrayBuilder::new(Integer(Int64)) catch {
    err => return Fail("id builder failed: \{format_arrow_error(err)}")
  }
  let label_builder = @arrow.ArrayBuilder::new(Utf8) catch {
    err => return Fail("label builder failed: \{format_arrow_error(err)}")
  }
  let flag_builder = @arrow.ArrayBuilder::new(Boolean) catch {
    err => return Fail("flag builder failed: \{format_arrow_error(err)}")
  }
  for row in rows {
    let r1 : Result[Unit, @arrow.ArrowError] = Ok(
      id_builder.append(row.id.map(fn(v) { @arrow.Scalar::Signed(v) })),
    ) catch {
      err => Err(err)
    }
    match r1 {
      Ok(_) => ()
      Err(err) => return Fail("id append failed: \{format_arrow_error(err)}")
    }
    let r2 : Result[Unit, @arrow.ArrowError] = Ok(
      label_builder.append(row.label.map(fn(v) { @arrow.Scalar::Text(v) })),
    ) catch {
      err => Err(err)
    }
    match r2 {
      Ok(_) => ()
      Err(err) => return Fail("label append failed: \{format_arrow_error(err)}")
    }
    let r3 : Result[Unit, @arrow.ArrowError] = Ok(
      flag_builder.append(row.flag.map(fn(v) { @arrow.Scalar::Boolean(v) })),
    ) catch {
      err => Err(err)
    }
    match r3 {
      Ok(_) => ()
      Err(err) => return Fail("flag append failed: \{format_arrow_error(err)}")
    }
  }
  let id_col = id_builder.finish() catch {
    err => return Fail("id finish failed: \{format_arrow_error(err)}")
  }
  let label_col = label_builder.finish() catch {
    err => return Fail("label finish failed: \{format_arrow_error(err)}")
  }
  let flag_col = flag_builder.finish() catch {
    err => return Fail("flag finish failed: \{format_arrow_error(err)}")
  }
  let batch = @arrow.RecordBatch::new(schema, [id_col, label_col, flag_col]) catch {
    err => return Fail("batch construction failed: \{format_arrow_error(err)}")
  }
  let expected_rows = rows.length().to_int64()

  // 1. IPC Stream round-trip
  let stream_bytes = @ipc.write_stream(schema, [batch]) catch {
    err => return Fail("write_stream failed: \{format_arrow_error(err)}")
  }
  let stream_decoded = @ipc.read_stream(stream_bytes) catch {
    err => return Fail("read_stream failed: \{format_arrow_error(err)}")
  }
  match
    check_decoded_rows("stream", stream_decoded, schema, rows, expected_rows) {
    Pass => ()
    other => return other
  }

  // 2. Uncompressed IPC File round-trip
  let file_bytes = @ipc.write_file(schema, [batch]) catch {
    err => return Fail("write_file failed: \{format_arrow_error(err)}")
  }
  let file_decoded = @ipc.read_file(file_bytes) catch {
    err => return Fail("read_file failed: \{format_arrow_error(err)}")
  }
  match check_decoded_rows("file", file_decoded, schema, rows, expected_rows) {
    Pass => ()
    other => return other
  }

  // 3. LZ4-compressed IPC File round-trip
  let lz4_bytes = @ipc.write_file_lz4(schema, [batch]) catch {
    err => return Fail("write_file_lz4 failed: \{format_arrow_error(err)}")
  }
  let lz4_decoded = @ipc.read_file(lz4_bytes) catch {
    err => return Fail("read_file(lz4) failed: \{format_arrow_error(err)}")
  }
  check_decoded_rows("file_lz4", lz4_decoded, schema, rows, expected_rows)
}

///|
fn check_decoded_rows(
  label : String,
  decoded : @ipc.IpcData,
  schema : @arrow.Schema,
  rows : Array[ScalarRow],
  expected_rows : Int64,
) -> @fuzz.FuzzVerdict {
  if decoded.schema != schema {
    return Fail("\{label}: schema mismatch after round-trip")
  }
  if decoded.batches.length() != 1 {
    return Fail("\{label}: expected 1 batch, got \{decoded.batches.length()}")
  }
  let batch = decoded.batches[0]
  if batch.num_rows != expected_rows {
    return Fail(
      "\{label}: expected \{expected_rows} rows, got \{batch.num_rows}",
    )
  }
  let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
    err => Err(err)
  }
  match valid {
    Ok(_) => ()
    Err(err) =>
      return Fail("\{label}: validate_full failed: \{format_arrow_error(err)}")
  }
  let ids = @arrow.PrimitiveArray::signed(batch.columns[0]) catch {
    err =>
      return Fail(
        "\{label}: signed array view failed: \{format_arrow_error(err)}",
      )
  }
  let labels = @arrow.StringArray::new(batch.columns[1]) catch {
    err =>
      return Fail(
        "\{label}: string array view failed: \{format_arrow_error(err)}",
      )
  }
  let flags = @arrow.PrimitiveArray::boolean(batch.columns[2]) catch {
    err =>
      return Fail(
        "\{label}: boolean array view failed: \{format_arrow_error(err)}",
      )
  }
  for i = 0; i < rows.length(); i = i + 1 {
    let idx = i.to_int64()
    let got_id = ids.get(idx) catch {
      err =>
        return Fail("\{label}: ids.get(\{i}) failed: \{format_arrow_error(err)}")
    }
    if got_id != rows[i].id {
      return Fail("\{label}: id mismatch at row \{i}")
    }
    let got_label = labels.get(idx) catch {
      err =>
        return Fail(
          "\{label}: labels.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if got_label != rows[i].label {
      return Fail("\{label}: label mismatch at row \{i}")
    }
    let got_flag = flags.get(idx) catch {
      err =>
        return Fail(
          "\{label}: flags.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if got_flag != rows[i].flag {
      return Fail("\{label}: flag mismatch at row \{i}")
    }
  }
  Pass
}
