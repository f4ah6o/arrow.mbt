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
fn next_range(u : @gen.Unstructured, lo : Int32, hi : Int32) -> Int32 {
  if hi <= lo {
    return lo
  }
  lo + u.next_byte().to_int() % (hi - lo + 1)
}

///|
fn make_validity_bitmap(
  flags : Array[Bool],
) -> @arrow.Bitmap raise @arrow.ArrowError {
  let len = flags.length()
  let byte_len = (len + 7) / 8
  let bytes = FixedArray::make(byte_len, b'\x00')
  for i = 0; i < len; i = i + 1 {
    if flags[i] {
      let idx = i / 8
      let bit = 1 << (i % 8)
      bytes[idx] = (bytes[idx].to_int() | bit).to_byte()
    }
  }
  @arrow.Bitmap::new(
    @arrow.Buffer::new(Bytes::from_array(bytes[:])).view(),
    len.to_int64(),
  )
}

///|
fn make_i32_offsets_buffer(offsets : Array[Int32]) -> @arrow.BufferView {
  let bytes = Bytes::makei(offsets.length() * 4, i => {
    let val = offsets[i / 4]
    (val >> (8 * (i % 4))).to_byte()
  })
  @arrow.Buffer::new(bytes).view()
}

///|
fn build_utf8_array(
  values : Array[String?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let builder = @arrow.ArrayBuilder::new(Utf8)
  for value in values {
    builder.append(value.map(fn(s) { @arrow.Scalar::Text(s) }))
  }
  builder.finish()
}

///|
fn build_int64_array(
  values : Array[Int64?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let builder = @arrow.ArrayBuilder::new(Integer(Int64))
  for value in values {
    builder.append(value.map(fn(v) { @arrow.Scalar::Signed(v) }))
  }
  builder.finish()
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
/// Builds a nested RecordBatch with Struct, List, and FixedSizeList columns
/// to seed IPC Stream, File, and LZ4 byte-mutation campaigns.
pub fn seed_nested_batch() -> (@arrow.Schema, @arrow.RecordBatch) {
  let struct_type : @arrow.DataType = Struct([
    try! @arrow.Field::new("n", Integer(Int64)),
    try! @arrow.Field::new("s", Utf8),
  ])
  let list_type : @arrow.DataType = List(try! @arrow.Field::new("item", Utf8))
  let fsl_type : @arrow.DataType = FixedSizeList(
    try! @arrow.Field::new("item", Integer(Int64)),
    2,
  )
  let schema = try! @arrow.Schema::new([
    @arrow.Field::new("rec", struct_type),
    @arrow.Field::new("tags", list_type),
    @arrow.Field::new("pair", fsl_type),
  ])

  let struct_n = try! build_int64_array([Some(10L), None, Some(-7L)])
  let struct_s = try! build_utf8_array([Some("alpha"), Some(""), None])
  let struct_col = try! @arrow.ArrayData::new(
    struct_type,
    3L,
    validity=try! make_validity_bitmap([true, false, true]),
    children=[struct_n, struct_s],
  )

  let list_items = try! build_utf8_array([Some("a"), None, Some("bc")])
  let list_col = try! @arrow.ArrayData::new(
    list_type,
    3L,
    validity=try! make_validity_bitmap([true, false, true]),
    buffers=[make_i32_offsets_buffer([0, 2, 2, 3])],
    children=[list_items],
  )

  let fsl_items = try! build_int64_array([
    Some(1L),
    Some(2L),
    None,
    Some(4L),
    Some(5L),
    None,
  ])
  let fsl_col = try! @arrow.ArrayData::new(
    fsl_type,
    3L,
    validity=try! make_validity_bitmap([true, false, true]),
    children=[fsl_items],
  )

  let batch = try! @arrow.RecordBatch::new(schema, [
    struct_col, list_col, fsl_col,
  ])
  (schema, batch)
}

///|
/// Builds dictionary-encoded batches (base + extended delta) to seed dictionary
/// and delta IPC stream/file fuzzing campaigns.
pub fn seed_dictionary_batches() -> (
  @arrow.Schema,
  @arrow.RecordBatch,
  @arrow.RecordBatch,
) {
  let dict_type : @arrow.DataType = Dictionary(UInt8, Utf8, false)
  let schema = try! @arrow.Schema::new([@arrow.Field::new("cat", dict_type)])
  let base_dict = try! build_utf8_array([Some("red"), Some("blue")])
  let ext_dict = try! build_utf8_array([
    Some("red"),
    Some("blue"),
    Some("green"),
  ])
  let first_col = try! @arrow.ArrayData::new(
    dict_type,
    3L,
    buffers=[@arrow.Buffer::new(b"\x00\x01\x00").view()],
    validity=try! make_validity_bitmap([true, false, true]),
    dictionary=base_dict,
  )
  let second_col = try! @arrow.ArrayData::new(
    dict_type,
    3L,
    buffers=[@arrow.Buffer::new(b"\x02\x01\x00").view()],
    validity=try! make_validity_bitmap([true, true, false]),
    dictionary=ext_dict,
  )
  let first = try! @arrow.RecordBatch::new(schema, [first_col])
  let second = try! @arrow.RecordBatch::new(schema, [second_col])
  (schema, first, second)
}

///|
/// Builds a RecordBatch with BinaryView and Utf8View columns covering empty,
/// inline (<= 12 bytes), out-of-line (> 12 bytes), and null slots.
pub fn seed_view_batch() -> (@arrow.Schema, @arrow.RecordBatch) {
  let schema = try! @arrow.Schema::new([
    @arrow.Field::new("bin_v", BinaryView),
    @arrow.Field::new("str_v", Utf8View),
  ])
  let bin_b = try! @arrow.ArrayBuilder::new(BinaryView)
  try! bin_b.append(Some(ByteString(b"")))
  try! bin_b.append(Some(ByteString(b"short-bytes!")))
  try! bin_b.append(Some(ByteString(b"out-of-line-binary-payload-012345")))
  try! bin_b.append(None)
  let str_b = try! @arrow.ArrayBuilder::new(Utf8View)
  try! str_b.append(Some(Text("inline")))
  try! str_b.append(None)
  try! str_b.append(Some(Text("this string exceeds twelve inline bytes")))
  try! str_b.append(Some(Text("")))
  let batch = try! @arrow.RecordBatch::new(schema, [
    try! bin_b.finish(),
    try! str_b.finish(),
  ])
  (schema, batch)
}

///|
/// Builds a Map(Struct(key: Utf8 non-null, value: Int64 nullable)) RecordBatch
/// to seed IPC Stream, File, and LZ4 byte-mutation campaigns.
pub fn seed_map_batch() -> (@arrow.Schema, @arrow.RecordBatch) {
  let entry_type : @arrow.DataType = Struct([
    try! @arrow.Field::new("key", Utf8, nullable=false),
    try! @arrow.Field::new("value", Integer(Int64)),
  ])
  let map_type : @arrow.DataType = Map(
    try! @arrow.Field::new("entries", entry_type, nullable=false),
    false,
  )
  let schema = try! @arrow.Schema::new([@arrow.Field::new("props", map_type)])
  let keys = try! build_utf8_array([Some("k1"), Some("k2"), Some("k3")])
  let vals = try! build_int64_array([Some(100L), None, Some(-5L)])
  let entries = try! @arrow.ArrayData::new(entry_type, 3L, children=[keys, vals])
  let col = try! @arrow.ArrayData::new(
    map_type,
    3L,
    validity=try! make_validity_bitmap([true, false, true]),
    buffers=[make_i32_offsets_buffer([0, 2, 2, 3])],
    children=[entries],
  )
  let batch = try! @arrow.RecordBatch::new(schema, [col])
  (schema, batch)
}

///|
/// Returns valid IPC Stream seeds (empty schema, scalar, nested, dictionary,
/// dictionary-delta, and sliced batches) so the byte mutator reaches all paths.
pub fn ipc_stream_seeds() -> Array[Bytes] {
  let (schema, batch) = seed_scalar_batch()
  let (nested_schema, nested_batch) = seed_nested_batch()
  let (dict_schema, dict_first, dict_second) = seed_dictionary_batches()
  let (view_schema, view_batch) = seed_view_batch()
  let (map_schema, map_batch) = seed_map_batch()
  let empty_schema = @arrow.Schema::new([])
  let sliced = try! batch.slice(1L, 2L)
  [
    b"",
    b"\xff\xff\xff\xff\x00\x00\x00\x00",
    try! @ipc.write_stream(empty_schema, []),
    try! @ipc.write_stream(schema, [batch]),
    try! @ipc.write_stream(schema, [sliced]),
    try! @ipc.write_stream(nested_schema, [nested_batch]),
    try! @ipc.write_stream(dict_schema, [dict_first, dict_second]),
    try! @ipc.write_stream_with_dictionary_deltas(dict_schema, [
      dict_first, dict_second,
    ]),
    try! @ipc.write_stream(view_schema, [view_batch]),
    try! @ipc.write_stream(map_schema, [map_batch]),
  ]
}

///|
/// Returns valid IPC File seeds (uncompressed, LZ4-compressed, nested,
/// dictionary, and sliced) plus magic fragments to guide mutation deeply.
pub fn ipc_file_seeds() -> Array[Bytes] {
  let (schema, batch) = seed_scalar_batch()
  let (nested_schema, nested_batch) = seed_nested_batch()
  let (dict_schema, dict_first, _) = seed_dictionary_batches()
  let (view_schema, view_batch) = seed_view_batch()
  let (map_schema, map_batch) = seed_map_batch()
  let empty_schema = @arrow.Schema::new([])
  let lz4_struct_schema = @arrow.Schema::new([nested_schema.fields[0]])
  let lz4_struct_batch = try! @arrow.RecordBatch::new(lz4_struct_schema, [
    nested_batch.columns[0],
  ])
  let lz4_list_schema = @arrow.Schema::new([nested_schema.fields[1]])
  let lz4_list_batch = try! @arrow.RecordBatch::new(lz4_list_schema, [
    nested_batch.columns[1],
  ])
  [
    b"",
    b"ARROW1\x00\x00ARROW1",
    try! @ipc.write_file(empty_schema, []),
    try! @ipc.write_file(schema, [batch]),
    try! @ipc.write_file_lz4(schema, [batch]),
    try! @ipc.write_file(nested_schema, [nested_batch]),
    try! @ipc.write_file_lz4(lz4_struct_schema, [lz4_struct_batch]),
    try! @ipc.write_file_lz4(lz4_list_schema, [lz4_list_batch]),
    try! @ipc.write_file(dict_schema, [dict_first]),
    try! @ipc.write_file(view_schema, [view_batch]),
    try! @ipc.write_file(map_schema, [map_batch]),
    try! @ipc.write_file_lz4(map_schema, [map_batch]),
  ]
}

///|
/// Feedback-guided IPC Stream target: untrusted bytes must either decode into
/// fully valid RecordBatches or raise a typed ArrowError without panicking.
pub fn fuzz_ipc_stream_target(
  input : Bytes,
) -> (@fuzz.FuzzVerdict, Array[Int32]) {
  let features : Array[Int32] = []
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
          Ok(_) => features.push(50)
          // Physical layout is validated on decode; logical value checks
          // (such as UTF-8 validity) are deferred to validate_full() by design.
          Err(Invalid(_)) => features.push(51)
          Err(err) =>
            return (
              Fail(
                "decoded stream batch \{i} raised unexpected validate_full error: \{format_arrow_error(err)}",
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
pub fn fuzz_ipc_file_target(input : Bytes) -> (@fuzz.FuzzVerdict, Array[Int32]) {
  let features : Array[Int32] = []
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
          Ok(_) => features.push(50)
          // Physical layout is validated on decode; logical value checks
          // (such as UTF-8 validity) are deferred to validate_full() by design.
          Err(Invalid(_)) => features.push(51)
          Err(err) =>
            return (
              Fail(
                "decoded file batch \{i} raised unexpected validate_full error: \{format_arrow_error(err)}",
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
    { id, label, flag, }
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
        return Fail(
          "\{label}: ids.get(\{i}) failed: \{format_arrow_error(err)}",
        )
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

///|
/// Structured generator for nested RecordBatches (Struct + List + FixedSizeList)
/// with nullable parents, nullable children, and random slicing.
pub struct NestedRow {
  struct_valid : Bool
  struct_n : Int64?
  struct_s : String?
  list_valid : Bool
  list_items : Array[String?]
  pair_valid : Bool
  pair_a : Int64?
  pair_b : Int64?
}

///|
pub struct NestedCase {
  rows : Array[NestedRow]
  slice_offset : Int32
  slice_len : Int32
}

///|
pub fn nested_case_gen() -> @gen.Gen[NestedCase] {
  @gen.Gen::new(fn(u : @gen.Unstructured) -> NestedCase {
    let count = next_range(u, 0, 12)
    let rows : Array[NestedRow] = []
    for _ in 0..<count {
      let struct_valid = u.next_bool()
      let struct_n : Int64? = if u.next_bool() {
        Some(u.next_int64())
      } else {
        None
      }
      let struct_s : String? = if u.next_bool() {
        Some(u.next_ascii_string(max_len=16))
      } else {
        None
      }
      let list_valid = u.next_bool()
      let list_len = next_range(u, 0, 5)
      let list_items : Array[String?] = []
      for _ in 0..<list_len {
        if u.next_bool() {
          list_items.push(Some(u.next_ascii_string(max_len=12)))
        } else {
          list_items.push(None)
        }
      }
      let pair_valid = u.next_bool()
      let pair_a : Int64? = if u.next_bool() {
        Some(u.next_int64())
      } else {
        None
      }
      let pair_b : Int64? = if u.next_bool() {
        Some(u.next_int64())
      } else {
        None
      }
      rows.push({
        struct_valid,
        struct_n,
        struct_s,
        list_valid,
        list_items,
        pair_valid,
        pair_a,
        pair_b,
      })
    }
    let slice_offset = if count == 0 { 0 } else { next_range(u, 0, count) }
    let slice_len = if slice_offset >= count {
      0
    } else {
      next_range(u, 0, count - slice_offset)
    }
    { rows, slice_offset, slice_len, }
  })
}

///|
/// Verifies nested Struct, List, and FixedSizeList (including sliced batches)
/// across IPC Stream, uncompressed File, and LZ4-compressed File round-trips.
pub fn verify_nested_roundtrip(nc : NestedCase) -> @fuzz.FuzzVerdict {
  let struct_type : @arrow.DataType = Struct([
    try! @arrow.Field::new("n", Integer(Int64)),
    try! @arrow.Field::new("s", Utf8),
  ])
  let list_type : @arrow.DataType = List(try! @arrow.Field::new("item", Utf8))
  let fsl_type : @arrow.DataType = FixedSizeList(
    try! @arrow.Field::new("item", Integer(Int64)),
    2,
  )
  let schema = @arrow.Schema::new([
    @arrow.Field::new("rec", struct_type),
    @arrow.Field::new("tags", list_type),
    @arrow.Field::new("pair", fsl_type),
  ]) catch {
    err => return Fail("nested schema failed: \{format_arrow_error(err)}")
  }

  let struct_flags : Array[Bool] = []
  let struct_ns : Array[Int64?] = []
  let struct_ss : Array[String?] = []
  let list_flags : Array[Bool] = []
  let list_offsets : Array[Int32] = [0]
  let list_all_items : Array[String?] = []
  let pair_flags : Array[Bool] = []
  let pair_items : Array[Int64?] = []

  for row in nc.rows {
    struct_flags.push(row.struct_valid)
    struct_ns.push(row.struct_n)
    struct_ss.push(row.struct_s)
    list_flags.push(row.list_valid)
    for item in row.list_items {
      list_all_items.push(item)
    }
    list_offsets.push(list_all_items.length())
    pair_flags.push(row.pair_valid)
    pair_items.push(row.pair_a)
    pair_items.push(row.pair_b)
  }

  let total_rows = nc.rows.length().to_int64()
  let struct_col = @arrow.ArrayData::new(
    struct_type,
    total_rows,
    validity=make_validity_bitmap(struct_flags) catch {
      err => return Fail("struct validity failed: \{format_arrow_error(err)}")
    },
    children=[
      build_int64_array(struct_ns) catch {
        err => return Fail("struct n failed: \{format_arrow_error(err)}")
      },
      build_utf8_array(struct_ss) catch {
        err => return Fail("struct s failed: \{format_arrow_error(err)}")
      },
    ],
  ) catch {
    err => return Fail("struct col failed: \{format_arrow_error(err)}")
  }
  let list_col = @arrow.ArrayData::new(
    list_type,
    total_rows,
    validity=make_validity_bitmap(list_flags) catch {
      err => return Fail("list validity failed: \{format_arrow_error(err)}")
    },
    buffers=[make_i32_offsets_buffer(list_offsets)],
    children=[
      build_utf8_array(list_all_items) catch {
        err => return Fail("list items failed: \{format_arrow_error(err)}")
      },
    ],
  ) catch {
    err => return Fail("list col failed: \{format_arrow_error(err)}")
  }
  let fsl_col = @arrow.ArrayData::new(
    fsl_type,
    total_rows,
    validity=make_validity_bitmap(pair_flags) catch {
      err => return Fail("fsl validity failed: \{format_arrow_error(err)}")
    },
    children=[
      build_int64_array(pair_items) catch {
        err => return Fail("fsl items failed: \{format_arrow_error(err)}")
      },
    ],
  ) catch {
    err => return Fail("fsl col failed: \{format_arrow_error(err)}")
  }

  let full_batch = @arrow.RecordBatch::new(schema, [
    struct_col, list_col, fsl_col,
  ]) catch {
    err => return Fail("nested batch failed: \{format_arrow_error(err)}")
  }
  let sliced = full_batch.slice(
    nc.slice_offset.to_int64(),
    nc.slice_len.to_int64(),
  ) catch {
    err => return Fail("nested slice failed: \{format_arrow_error(err)}")
  }
  let expected : Array[NestedRow] = []
  for i = nc.slice_offset; i < nc.slice_offset + nc.slice_len; i = i + 1 {
    expected.push(nc.rows[i])
  }

  // 1. Stream round-trip
  let stream_bytes = @ipc.write_stream(schema, [sliced]) catch {
    err => return Fail("nested write_stream failed: \{format_arrow_error(err)}")
  }
  let stream_decoded = @ipc.read_stream(stream_bytes) catch {
    err => return Fail("nested read_stream failed: \{format_arrow_error(err)}")
  }
  match
    check_nested_decoded("nested_stream", stream_decoded, schema, expected) {
    Pass => ()
    other => return other
  }

  // 2. Uncompressed File round-trip
  let file_bytes = @ipc.write_file(schema, [sliced]) catch {
    err => return Fail("nested write_file failed: \{format_arrow_error(err)}")
  }
  let file_decoded = @ipc.read_file(file_bytes) catch {
    err => return Fail("nested read_file failed: \{format_arrow_error(err)}")
  }
  match check_nested_decoded("nested_file", file_decoded, schema, expected) {
    Pass => ()
    other => return other
  }

  // 3. LZ4 File round-trip (Struct + List + FixedSizeList with scalar leaves are supported)
  let lz4_bytes = @ipc.write_file_lz4(schema, [sliced]) catch {
    err =>
      return Fail("nested write_file_lz4 failed: \{format_arrow_error(err)}")
  }
  let lz4_decoded = @ipc.read_file(lz4_bytes) catch {
    err =>
      return Fail("nested read_file(lz4) failed: \{format_arrow_error(err)}")
  }
  check_nested_decoded("nested_file_lz4", lz4_decoded, schema, expected)
}

///|
fn check_nested_decoded(
  label : String,
  decoded : @ipc.IpcData,
  schema : @arrow.Schema,
  expected : Array[NestedRow],
) -> @fuzz.FuzzVerdict {
  if decoded.schema != schema {
    return Fail("\{label}: schema mismatch")
  }
  if decoded.batches.length() != 1 {
    return Fail("\{label}: expected 1 batch, got \{decoded.batches.length()}")
  }
  let batch = decoded.batches[0]
  if batch.num_rows != expected.length().to_int64() {
    return Fail("\{label}: row count mismatch")
  }
  let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
    err => Err(err)
  }
  match valid {
    Ok(_) => ()
    Err(err) =>
      return Fail("\{label}: validate_full failed: \{format_arrow_error(err)}")
  }
  let rec_view = @arrow.NestedArray::new(batch.columns[0]) catch {
    err =>
      return Fail("\{label}: struct view failed: \{format_arrow_error(err)}")
  }
  let list_view = @arrow.NestedArray::new(batch.columns[1]) catch {
    err => return Fail("\{label}: list view failed: \{format_arrow_error(err)}")
  }
  let fsl_view = @arrow.NestedArray::new(batch.columns[2]) catch {
    err => return Fail("\{label}: fsl view failed: \{format_arrow_error(err)}")
  }
  for i = 0; i < expected.length(); i = i + 1 {
    let idx = i.to_int64()
    let row = expected[i]
    let got_rec = rec_view.get(idx) catch {
      err =>
        return Fail(
          "\{label}: rec.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if !row.struct_valid {
      if !(got_rec is None) {
        return Fail("\{label}: expected null struct at row \{i}")
      }
    } else {
      match got_rec {
        Some(Fields(fields)) => {
          let n_arr = @arrow.PrimitiveArray::signed(fields[0]) catch {
            err =>
              return Fail(
                "\{label}: struct.n view failed: \{format_arrow_error(err)}",
              )
          }
          let s_arr = @arrow.StringArray::new(fields[1]) catch {
            err =>
              return Fail(
                "\{label}: struct.s view failed: \{format_arrow_error(err)}",
              )
          }
          let got_n = n_arr.get(0L) catch {
            err =>
              return Fail(
                "\{label}: struct.n.get failed: \{format_arrow_error(err)}",
              )
          }
          let got_s = s_arr.get(0L) catch {
            err =>
              return Fail(
                "\{label}: struct.s.get failed: \{format_arrow_error(err)}",
              )
          }
          if got_n != row.struct_n || got_s != row.struct_s {
            return Fail("\{label}: struct value mismatch at row \{i}")
          }
        }
        _ => return Fail("\{label}: expected struct Fields at row \{i}")
      }
    }

    let got_list = list_view.get(idx) catch {
      err =>
        return Fail(
          "\{label}: list.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if !row.list_valid {
      if !(got_list is None) {
        return Fail("\{label}: expected null list at row \{i}")
      }
    } else {
      match got_list {
        Some(Elements(elems)) => {
          if elems.length != row.list_items.length().to_int64() {
            return Fail("\{label}: list length mismatch at row \{i}")
          }
          let str_elems = @arrow.StringArray::new(elems) catch {
            err =>
              return Fail(
                "\{label}: list elem view failed: \{format_arrow_error(err)}",
              )
          }
          for j = 0; j < row.list_items.length(); j = j + 1 {
            let got_item = str_elems.get(j.to_int64()) catch {
              err =>
                return Fail(
                  "\{label}: list elem get failed: \{format_arrow_error(err)}",
                )
            }
            if got_item != row.list_items[j] {
              return Fail("\{label}: list item mismatch at row \{i} elem \{j}")
            }
          }
        }
        _ => return Fail("\{label}: expected list Elements at row \{i}")
      }
    }

    let got_pair = fsl_view.get(idx) catch {
      err =>
        return Fail(
          "\{label}: fsl.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if !row.pair_valid {
      if !(got_pair is None) {
        return Fail("\{label}: expected null fsl at row \{i}")
      }
    } else {
      match got_pair {
        Some(Elements(elems)) => {
          if elems.length != 2L {
            return Fail("\{label}: fsl length != 2 at row \{i}")
          }
          let int_elems = @arrow.PrimitiveArray::signed(elems) catch {
            err =>
              return Fail(
                "\{label}: fsl elem view failed: \{format_arrow_error(err)}",
              )
          }
          let ga = int_elems.get(0L) catch {
            err =>
              return Fail(
                "\{label}: fsl elem 0 get failed: \{format_arrow_error(err)}",
              )
          }
          let gb = int_elems.get(1L) catch {
            err =>
              return Fail(
                "\{label}: fsl elem 1 get failed: \{format_arrow_error(err)}",
              )
          }
          if ga != row.pair_a || gb != row.pair_b {
            return Fail("\{label}: fsl value mismatch at row \{i}")
          }
        }
        _ => return Fail("\{label}: expected fsl Elements at row \{i}")
      }
    }
  }
  Pass
}

///|
/// Structured generator for two-batch Dictionary(UInt8, Utf8) scenarios with
/// base + delta extension, replacement, nullable indices, and slicing.
pub struct DictionaryCase {
  base_dict : Array[String?]
  delta_extra : Array[String?]
  batch1_indices : Array[Int32?]
  batch2_indices : Array[Int32?]
  slice1_offset : Int32
  slice1_len : Int32
}

///|
pub fn dictionary_case_gen() -> @gen.Gen[DictionaryCase] {
  @gen.Gen::new(fn(u : @gen.Unstructured) -> DictionaryCase {
    let base_len = next_range(u, 1, 6)
    let base_dict : Array[String?] = []
    for _ in 0..<base_len {
      if u.next_bool() {
        base_dict.push(Some(u.next_ascii_string(max_len=12)))
      } else {
        base_dict.push(None)
      }
    }
    let extra_len = next_range(u, 0, 5)
    let delta_extra : Array[String?] = []
    for _ in 0..<extra_len {
      if u.next_bool() {
        delta_extra.push(Some(u.next_ascii_string(max_len=12)))
      } else {
        delta_extra.push(None)
      }
    }
    let b1_len = next_range(u, 0, 12)
    let batch1_indices : Array[Int32?] = []
    for _ in 0..<b1_len {
      if u.next_bool() {
        batch1_indices.push(Some(next_range(u, 0, base_len - 1)))
      } else {
        batch1_indices.push(None)
      }
    }
    let combined_len = base_len + extra_len
    let b2_len = next_range(u, 0, 12)
    let batch2_indices : Array[Int32?] = []
    for _ in 0..<b2_len {
      if u.next_bool() {
        batch2_indices.push(Some(next_range(u, 0, combined_len - 1)))
      } else {
        batch2_indices.push(None)
      }
    }
    let slice1_offset = if b1_len == 0 { 0 } else { next_range(u, 0, b1_len) }
    let slice1_len = if slice1_offset >= b1_len {
      0
    } else {
      next_range(u, 0, b1_len - slice1_offset)
    }
    {
      base_dict,
      delta_extra,
      batch1_indices,
      batch2_indices,
      slice1_offset,
      slice1_len,
    }
  })
}

///|
fn build_dict_column(
  dict_type : @arrow.DataType,
  dict_values : Array[String?],
  indices : Array[Int32?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let dict_arr = build_utf8_array(dict_values)
  let flags : Array[Bool] = []
  let idx_bytes = FixedArray::make(indices.length(), b'\x00')
  for i = 0; i < indices.length(); i = i + 1 {
    match indices[i] {
      Some(v) => {
        flags.push(true)
        idx_bytes[i] = v.to_byte()
      }
      None => flags.push(false)
    }
  }
  @arrow.ArrayData::new(
    dict_type,
    indices.length().to_int64(),
    buffers=[@arrow.Buffer::new(Bytes::from_array(idx_bytes[:])).view()],
    validity=make_validity_bitmap(flags),
    dictionary=dict_arr,
  )
}

///|
fn check_dict_batch(
  label : String,
  batch : @arrow.RecordBatch,
  dict_values : Array[String?],
  indices : Array[Int32?],
) -> @fuzz.FuzzVerdict {
  if batch.num_rows != indices.length().to_int64() {
    return Fail("\{label}: row count mismatch")
  }
  let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
    err => Err(err)
  }
  match valid {
    Ok(_) => ()
    Err(err) =>
      return Fail("\{label}: validate_full failed: \{format_arrow_error(err)}")
  }
  let col = batch.columns[0]
  let view = @arrow.NestedArray::new(col) catch {
    err => return Fail("\{label}: dict view failed: \{format_arrow_error(err)}")
  }
  for i = 0; i < indices.length(); i = i + 1 {
    let expected_val : String? = match indices[i] {
      None => None
      Some(idx) => dict_values[idx]
    }
    let got = view.get(i.to_int64()) catch {
      err =>
        return Fail(
          "\{label}: dict.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    match (indices[i], got) {
      (None, None) => ()
      (Some(_), Some(Value(val_arr))) => {
        let s = @arrow.StringArray::new(val_arr) catch {
          err =>
            return Fail(
              "\{label}: dict string view failed: \{format_arrow_error(err)}",
            )
        }
        let got_s = s.get(0L) catch {
          err =>
            return Fail(
              "\{label}: dict string get failed: \{format_arrow_error(err)}",
            )
        }
        if got_s != expected_val {
          return Fail("\{label}: dict value mismatch at row \{i}")
        }
      }
      _ => return Fail("\{label}: dict nullability mismatch at row \{i}")
    }
  }
  Pass
}

///|
/// Verifies Dictionary(UInt8, Utf8) round-trips through Stream, Stream with
/// dictionary deltas, and File (stable dictionary) with slicing.
pub fn verify_dictionary_roundtrip(dc : DictionaryCase) -> @fuzz.FuzzVerdict {
  let dict_type : @arrow.DataType = Dictionary(UInt8, Utf8, false)
  let schema = @arrow.Schema::new([@arrow.Field::new("cat", dict_type)]) catch {
    err => return Fail("dict schema failed: \{format_arrow_error(err)}")
  }
  let combined_dict : Array[String?] = []
  for v in dc.base_dict {
    combined_dict.push(v)
  }
  for v in dc.delta_extra {
    combined_dict.push(v)
  }
  let col1 = build_dict_column(dict_type, dc.base_dict, dc.batch1_indices) catch {
    err => return Fail("dict col1 failed: \{format_arrow_error(err)}")
  }
  let col2 = build_dict_column(dict_type, combined_dict, dc.batch2_indices) catch {
    err => return Fail("dict col2 failed: \{format_arrow_error(err)}")
  }
  let batch1 = @arrow.RecordBatch::new(schema, [col1]) catch {
    err => return Fail("dict batch1 failed: \{format_arrow_error(err)}")
  }
  let batch1_sliced = batch1.slice(
    dc.slice1_offset.to_int64(),
    dc.slice1_len.to_int64(),
  ) catch {
    err => return Fail("dict batch1 slice failed: \{format_arrow_error(err)}")
  }
  let batch2 = @arrow.RecordBatch::new(schema, [col2]) catch {
    err => return Fail("dict batch2 failed: \{format_arrow_error(err)}")
  }
  let expected1 : Array[Int32?] = []
  for i = dc.slice1_offset; i < dc.slice1_offset + dc.slice1_len; i = i + 1 {
    expected1.push(dc.batch1_indices[i])
  }

  // 1. Ordinary Stream (replacement when dictionary grows)
  let stream_bytes = @ipc.write_stream(schema, [batch1_sliced, batch2]) catch {
    err => return Fail("dict write_stream failed: \{format_arrow_error(err)}")
  }
  let stream_decoded = @ipc.read_stream(stream_bytes) catch {
    err => return Fail("dict read_stream failed: \{format_arrow_error(err)}")
  }
  if stream_decoded.batches.length() != 2 {
    return Fail("dict stream: expected 2 batches")
  }
  match
    check_dict_batch(
      "dict_stream_b0",
      stream_decoded.batches[0],
      dc.base_dict,
      expected1,
    ) {
    Pass => ()
    other => return other
  }
  match
    check_dict_batch(
      "dict_stream_b1",
      stream_decoded.batches[1],
      combined_dict,
      dc.batch2_indices,
    ) {
    Pass => ()
    other => return other
  }

  // 2. Stream with dictionary deltas
  let delta_bytes = @ipc.write_stream_with_dictionary_deltas(schema, [
    batch1_sliced, batch2,
  ]) catch {
    err =>
      return Fail(
        "dict write_stream_with_dictionary_deltas failed: \{format_arrow_error(err)}",
      )
  }
  let delta_decoded = @ipc.read_stream(delta_bytes) catch {
    err =>
      return Fail("dict delta read_stream failed: \{format_arrow_error(err)}")
  }
  if delta_decoded.batches.length() != 2 {
    return Fail("dict delta stream: expected 2 batches")
  }
  match
    check_dict_batch(
      "dict_delta_b0",
      delta_decoded.batches[0],
      dc.base_dict,
      expected1,
    ) {
    Pass => ()
    other => return other
  }
  match
    check_dict_batch(
      "dict_delta_b1",
      delta_decoded.batches[1],
      combined_dict,
      dc.batch2_indices,
    ) {
    Pass => ()
    other => return other
  }

  // 3. File round-trip with stable dictionary across two batches (full + sliced)
  let file_bytes = @ipc.write_file(schema, [batch1, batch1_sliced]) catch {
    err => return Fail("dict write_file failed: \{format_arrow_error(err)}")
  }
  let file_decoded = @ipc.read_file(file_bytes) catch {
    err => return Fail("dict read_file failed: \{format_arrow_error(err)}")
  }
  if file_decoded.batches.length() != 2 {
    return Fail("dict file: expected 2 batches")
  }
  match
    check_dict_batch(
      "dict_file_b0",
      file_decoded.batches[0],
      dc.base_dict,
      dc.batch1_indices,
    ) {
    Pass => ()
    other => return other
  }
  check_dict_batch(
    "dict_file_b1",
    file_decoded.batches[1],
    dc.base_dict,
    expected1,
  )
}

///|
/// Structured generator for Utf8View and BinaryView batches spanning empty,
/// inline (<= 12 bytes), out-of-line (> 12 bytes), nulls, and random slicing.
pub struct ViewRow {
  bin : Bytes?
  text : String?
}

///|
pub struct ViewCase {
  rows : Array[ViewRow]
  slice_offset : Int32
  slice_len : Int32
}

///|
pub fn view_case_gen() -> @gen.Gen[ViewCase] {
  @gen.Gen::new(fn(u : @gen.Unstructured) -> ViewCase {
    let count = next_range(u, 0, 14)
    let rows : Array[ViewRow] = []
    for _ in 0..<count {
      let bin : Bytes? = if u.next_bool() {
        let len = next_range(u, 0, 32)
        Some(Bytes::makei(len, _ => u.next_byte()))
      } else {
        None
      }
      let text : String? = if u.next_bool() {
        Some(u.next_ascii_string(max_len=32))
      } else {
        None
      }
      rows.push({ bin, text, })
    }
    let slice_offset = if count == 0 { 0 } else { next_range(u, 0, count) }
    let slice_len = if slice_offset >= count {
      0
    } else {
      next_range(u, 0, count - slice_offset)
    }
    { rows, slice_offset, slice_len, }
  })
}

///|
fn check_view_decoded(
  label : String,
  decoded : @ipc.IpcData,
  schema : @arrow.Schema,
  expected : Array[ViewRow],
) -> @fuzz.FuzzVerdict {
  if decoded.schema != schema {
    return Fail("\{label}: schema mismatch")
  }
  if decoded.batches.length() != 1 {
    return Fail("\{label}: expected 1 batch, got \{decoded.batches.length()}")
  }
  let batch = decoded.batches[0]
  if batch.num_rows != expected.length().to_int64() {
    return Fail("\{label}: row count mismatch")
  }
  let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
    err => Err(err)
  }
  match valid {
    Ok(_) => ()
    Err(err) =>
      return Fail("\{label}: validate_full failed: \{format_arrow_error(err)}")
  }
  let bin_view = @arrow.BinaryArray::new(batch.columns[0]) catch {
    err => return Fail("\{label}: bin view failed: \{format_arrow_error(err)}")
  }
  let str_view = @arrow.StringArray::new(batch.columns[1]) catch {
    err => return Fail("\{label}: str view failed: \{format_arrow_error(err)}")
  }
  for i = 0; i < expected.length(); i = i + 1 {
    let idx = i.to_int64()
    let got_bin = bin_view.get(idx) catch {
      err =>
        return Fail(
          "\{label}: bin.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    match (expected[i].bin, got_bin) {
      (None, None) => ()
      (Some(exp_b), Some(got_b)) =>
        if got_b.as_bytes_view() != exp_b[:] {
          return Fail("\{label}: binary view mismatch at row \{i}")
        }
      _ => return Fail("\{label}: binary view nullability mismatch at row \{i}")
    }
    let got_str = str_view.get(idx) catch {
      err =>
        return Fail(
          "\{label}: str.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if got_str != expected[i].text {
      return Fail("\{label}: utf8 view mismatch at row \{i}")
    }
  }
  Pass
}

///|
/// Verifies BinaryView and Utf8View batches (with random slicing) across IPC
/// Stream and uncompressed IPC File round-trips.
pub fn verify_view_roundtrip(vc : ViewCase) -> @fuzz.FuzzVerdict {
  let schema = @arrow.Schema::new([
    @arrow.Field::new("bin_v", BinaryView),
    @arrow.Field::new("str_v", Utf8View),
  ]) catch {
    err => return Fail("view schema failed: \{format_arrow_error(err)}")
  }
  let bin_builder = @arrow.ArrayBuilder::new(BinaryView) catch {
    err => return Fail("bin view builder failed: \{format_arrow_error(err)}")
  }
  let str_builder = @arrow.ArrayBuilder::new(Utf8View) catch {
    err => return Fail("str view builder failed: \{format_arrow_error(err)}")
  }
  for row in vc.rows {
    let r1 : Result[Unit, @arrow.ArrowError] = Ok(
      bin_builder.append(row.bin.map(fn(b) { @arrow.Scalar::ByteString(b) })),
    ) catch {
      err => Err(err)
    }
    match r1 {
      Ok(_) => ()
      Err(err) => return Fail("bin append failed: \{format_arrow_error(err)}")
    }
    let r2 : Result[Unit, @arrow.ArrowError] = Ok(
      str_builder.append(row.text.map(fn(s) { @arrow.Scalar::Text(s) })),
    ) catch {
      err => Err(err)
    }
    match r2 {
      Ok(_) => ()
      Err(err) => return Fail("str append failed: \{format_arrow_error(err)}")
    }
  }
  let bin_col = bin_builder.finish() catch {
    err => return Fail("bin finish failed: \{format_arrow_error(err)}")
  }
  let str_col = str_builder.finish() catch {
    err => return Fail("str finish failed: \{format_arrow_error(err)}")
  }
  let full_batch = @arrow.RecordBatch::new(schema, [bin_col, str_col]) catch {
    err => return Fail("view batch failed: \{format_arrow_error(err)}")
  }
  let sliced = full_batch.slice(
    vc.slice_offset.to_int64(),
    vc.slice_len.to_int64(),
  ) catch {
    err => return Fail("view slice failed: \{format_arrow_error(err)}")
  }
  let expected : Array[ViewRow] = []
  for i = vc.slice_offset; i < vc.slice_offset + vc.slice_len; i = i + 1 {
    expected.push(vc.rows[i])
  }

  let stream_bytes = @ipc.write_stream(schema, [sliced]) catch {
    err => return Fail("view write_stream failed: \{format_arrow_error(err)}")
  }
  let stream_decoded = @ipc.read_stream(stream_bytes) catch {
    err => return Fail("view read_stream failed: \{format_arrow_error(err)}")
  }
  match check_view_decoded("view_stream", stream_decoded, schema, expected) {
    Pass => ()
    other => return other
  }

  let file_bytes = @ipc.write_file(schema, [sliced]) catch {
    err => return Fail("view write_file failed: \{format_arrow_error(err)}")
  }
  let file_decoded = @ipc.read_file(file_bytes) catch {
    err => return Fail("view read_file failed: \{format_arrow_error(err)}")
  }
  check_view_decoded("view_file", file_decoded, schema, expected)
}

///|
/// Structured generator for Map(Struct(key: Utf8 non-null, value: Int64 nullable))
/// batches with nullable map rows, variable entry counts, and random slicing.
pub struct MapRow {
  valid : Bool
  entries : Array[(String, Int64?)]
}

///|
pub struct MapCase {
  rows : Array[MapRow]
  slice_offset : Int32
  slice_len : Int32
}

///|
pub fn map_case_gen() -> @gen.Gen[MapCase] {
  @gen.Gen::new(fn(u : @gen.Unstructured) -> MapCase {
    let count = next_range(u, 0, 12)
    let rows : Array[MapRow] = []
    for _ in 0..<count {
      let valid = u.next_bool()
      let n_entries = next_range(u, 0, 5)
      let entries : Array[(String, Int64?)] = []
      for _ in 0..<n_entries {
        let k = u.next_ascii_string(max_len=12)
        let v : Int64? = if u.next_bool() { Some(u.next_int64()) } else { None }
        entries.push((k, v))
      }
      rows.push({ valid, entries, })
    }
    let slice_offset = if count == 0 { 0 } else { next_range(u, 0, count) }
    let slice_len = if slice_offset >= count {
      0
    } else {
      next_range(u, 0, count - slice_offset)
    }
    { rows, slice_offset, slice_len, }
  })
}

///|
fn check_map_decoded(
  label : String,
  decoded : @ipc.IpcData,
  schema : @arrow.Schema,
  expected : Array[MapRow],
) -> @fuzz.FuzzVerdict {
  if decoded.schema != schema {
    return Fail("\{label}: schema mismatch")
  }
  if decoded.batches.length() != 1 {
    return Fail("\{label}: expected 1 batch, got \{decoded.batches.length()}")
  }
  let batch = decoded.batches[0]
  if batch.num_rows != expected.length().to_int64() {
    return Fail("\{label}: row count mismatch")
  }
  let valid : Result[Unit, @arrow.ArrowError] = Ok(batch.validate_full()) catch {
    err => Err(err)
  }
  match valid {
    Ok(_) => ()
    Err(err) =>
      return Fail("\{label}: validate_full failed: \{format_arrow_error(err)}")
  }
  let map_view = @arrow.NestedArray::new(batch.columns[0]) catch {
    err => return Fail("\{label}: map view failed: \{format_arrow_error(err)}")
  }
  for i = 0; i < expected.length(); i = i + 1 {
    let idx = i.to_int64()
    let row = expected[i]
    let got_row = map_view.get(idx) catch {
      err =>
        return Fail(
          "\{label}: map.get(\{i}) failed: \{format_arrow_error(err)}",
        )
    }
    if !row.valid {
      if !(got_row is None) {
        return Fail("\{label}: expected null map at row \{i}")
      }
    } else {
      match got_row {
        Some(Elements(entries_arr)) => {
          if entries_arr.length != row.entries.length().to_int64() {
            return Fail("\{label}: map entry count mismatch at row \{i}")
          }
          let entry_view = @arrow.NestedArray::new(entries_arr) catch {
            err =>
              return Fail(
                "\{label}: map entry view failed: \{format_arrow_error(err)}",
              )
          }
          for j = 0; j < row.entries.length(); j = j + 1 {
            let (exp_k, exp_v) = row.entries[j]
            let got_entry = entry_view.get(j.to_int64()) catch {
              err =>
                return Fail(
                  "\{label}: map entry get failed: \{format_arrow_error(err)}",
                )
            }
            match got_entry {
              Some(Fields(fields)) => {
                let k_arr = @arrow.StringArray::new(fields[0]) catch {
                  err =>
                    return Fail(
                      "\{label}: map key view failed: \{format_arrow_error(err)}",
                    )
                }
                let v_arr = @arrow.PrimitiveArray::signed(fields[1]) catch {
                  err =>
                    return Fail(
                      "\{label}: map val view failed: \{format_arrow_error(err)}",
                    )
                }
                let got_k = k_arr.get(0L) catch {
                  err =>
                    return Fail(
                      "\{label}: map key get failed: \{format_arrow_error(err)}",
                    )
                }
                let got_v = v_arr.get(0L) catch {
                  err =>
                    return Fail(
                      "\{label}: map val get failed: \{format_arrow_error(err)}",
                    )
                }
                if got_k != Some(exp_k) || got_v != exp_v {
                  return Fail(
                    "\{label}: map entry mismatch at row \{i} entry \{j}",
                  )
                }
              }
              _ =>
                return Fail(
                  "\{label}: expected map entry Fields at row \{i} entry \{j}",
                )
            }
          }
        }
        _ => return Fail("\{label}: expected map Elements at row \{i}")
      }
    }
  }
  Pass
}

///|
/// Verifies Map(Struct(key: Utf8, value: Int64?)) batches with slicing across
/// IPC Stream, uncompressed File, and LZ4-compressed File round-trips.
pub fn verify_map_roundtrip(mc : MapCase) -> @fuzz.FuzzVerdict {
  let entry_type : @arrow.DataType = Struct([
    try! @arrow.Field::new("key", Utf8, nullable=false),
    try! @arrow.Field::new("value", Integer(Int64)),
  ])
  let map_type : @arrow.DataType = Map(
    try! @arrow.Field::new("entries", entry_type, nullable=false),
    false,
  )
  let schema = @arrow.Schema::new([@arrow.Field::new("props", map_type)]) catch {
    err => return Fail("map schema failed: \{format_arrow_error(err)}")
  }
  let flags : Array[Bool] = []
  let offsets : Array[Int32] = [0]
  let all_keys : Array[String?] = []
  let all_vals : Array[Int64?] = []
  for row in mc.rows {
    flags.push(row.valid)
    for entry in row.entries {
      let (k, v) = entry
      all_keys.push(Some(k))
      all_vals.push(v)
    }
    offsets.push(all_keys.length())
  }
  let keys_col = build_utf8_array(all_keys) catch {
    err => return Fail("map keys failed: \{format_arrow_error(err)}")
  }
  let vals_col = build_int64_array(all_vals) catch {
    err => return Fail("map vals failed: \{format_arrow_error(err)}")
  }
  let entries_col = @arrow.ArrayData::new(
    entry_type,
    all_keys.length().to_int64(),
    children=[keys_col, vals_col],
  ) catch {
    err => return Fail("map entries failed: \{format_arrow_error(err)}")
  }
  let map_col = @arrow.ArrayData::new(
    map_type,
    mc.rows.length().to_int64(),
    validity=make_validity_bitmap(flags) catch {
      err => return Fail("map validity failed: \{format_arrow_error(err)}")
    },
    buffers=[make_i32_offsets_buffer(offsets)],
    children=[entries_col],
  ) catch {
    err => return Fail("map col failed: \{format_arrow_error(err)}")
  }
  let full_batch = @arrow.RecordBatch::new(schema, [map_col]) catch {
    err => return Fail("map batch failed: \{format_arrow_error(err)}")
  }
  let sliced = full_batch.slice(
    mc.slice_offset.to_int64(),
    mc.slice_len.to_int64(),
  ) catch {
    err => return Fail("map slice failed: \{format_arrow_error(err)}")
  }
  let expected : Array[MapRow] = []
  for i = mc.slice_offset; i < mc.slice_offset + mc.slice_len; i = i + 1 {
    expected.push(mc.rows[i])
  }

  let stream_bytes = @ipc.write_stream(schema, [sliced]) catch {
    err => return Fail("map write_stream failed: \{format_arrow_error(err)}")
  }
  let stream_decoded = @ipc.read_stream(stream_bytes) catch {
    err => return Fail("map read_stream failed: \{format_arrow_error(err)}")
  }
  match check_map_decoded("map_stream", stream_decoded, schema, expected) {
    Pass => ()
    other => return other
  }

  let file_bytes = @ipc.write_file(schema, [sliced]) catch {
    err => return Fail("map write_file failed: \{format_arrow_error(err)}")
  }
  let file_decoded = @ipc.read_file(file_bytes) catch {
    err => return Fail("map read_file failed: \{format_arrow_error(err)}")
  }
  match check_map_decoded("map_file", file_decoded, schema, expected) {
    Pass => ()
    other => return other
  }

  let lz4_bytes = @ipc.write_file_lz4(schema, [sliced]) catch {
    err => return Fail("map write_file_lz4 failed: \{format_arrow_error(err)}")
  }
  let lz4_decoded = @ipc.read_file(lz4_bytes) catch {
    err => return Fail("map read_file(lz4) failed: \{format_arrow_error(err)}")
  }
  check_map_decoded("map_file_lz4", lz4_decoded, schema, expected)
}
