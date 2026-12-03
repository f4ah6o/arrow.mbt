///|
test "stream message limit counts emitted replacements and excludes EOS" {
  let kind : @arrow.DataType = Dictionary(Int8, Utf8, false)
  let schema = @arrow.Schema::new([@arrow.Field::new("cat", kind)])
  let empty_batch = fn(values : @arrow.ArrayData) raise @arrow.ArrowError {
    let column = @arrow.ArrayData::new(
      kind,
      0L,
      buffers=[@arrow.Buffer::new(b"").view()],
      dictionary=values,
    )
    @arrow.RecordBatch::new(schema, [column])
  }
  let builder = @arrow.ArrayBuilder::new(Utf8)
  builder.append(Some(Text("")))
  let values = builder.finish()
  let a = empty_batch(values)
  let b = empty_batch(values.slice(0L, 0L))
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [a, b, b, a]
  let limits = { ..ReadLimits::default(), max_messages: 8, }
  let output = new_ipc_output()
  let blocks = output.write_batches(
    schema,
    batches,
    limits,
    allow_replacement=true,
  )
  assert_eq(blocks.dictionaries.length(), 3)
  assert_eq(blocks.records.length(), 4)
  output.write_eos()
  let decoded = read_stream(Bytes::from_array(output.bytes[:]), limits~)
  assert_eq(decoded.batches.length(), 4)
  let rejected = Ok(
    new_ipc_output().write_batches(
      schema,
      batches,
      { ..limits, max_messages: 7, },
      allow_replacement=true,
    ),
  ) catch {
    error => Err(error)
  }
  assert_true(rejected is Err(LimitExceeded("IPC writer message limit")))
}
