///|
fn fixed_fixture_column(
  kind : @arrow.DataType,
  first : @arrow.Scalar,
  last : @arrow.Scalar,
) -> @arrow.ArrayData raise @arrow.ArrowError {
  writer_column(kind, [None, Some(first), None, Some(last)])
}

///|
fn writer_fixed_fixture(file : Bool) -> Bytes raise @arrow.ArrowError {
  let columns : ReadOnlyArray[@arrow.ArrayData] = [
    fixed_fixture_column(
      FloatingPoint(Half),
      Float16Bits(0x8000),
      Float16Bits(0x0001),
    ),
    fixed_fixture_column(FloatingPoint(Single), Float32(-0.0F), Float32(1.5F)),
    fixed_fixture_column(FloatingPoint(Double), Float64(-0.0), Float64(-1.5)),
    fixed_fixture_column(
      Decimal(Decimal32, 8, 2),
      Decimal(-12345678N),
      Decimal(1N),
    ),
    fixed_fixture_column(
      Decimal(Decimal64, 18, -2),
      Decimal(-999999999999999999N),
      Decimal(42N),
    ),
    fixed_fixture_column(
      Decimal(Decimal128, 38, 3),
      Decimal(-123456789012345678901234567890N),
      Decimal(999N),
    ),
    fixed_fixture_column(
      Decimal(Decimal256, 60, 1),
      Decimal(-123456789012345678901234567890123456789012345678N),
      Decimal(123N),
    ),
    fixed_fixture_column(Date32, Temporal(Ticks(-1L)), Temporal(Ticks(1L))),
    fixed_fixture_column(
      Date64,
      Temporal(Ticks(-86400000L)),
      Temporal(Ticks(86400000L)),
    ),
    fixed_fixture_column(
      Time32(Second),
      Temporal(Ticks(0L)),
      Temporal(Ticks(86399L)),
    ),
    fixed_fixture_column(
      Time32(Millisecond),
      Temporal(Ticks(1000L)),
      Temporal(Ticks(86399999L)),
    ),
    fixed_fixture_column(
      Time64(Microsecond),
      Temporal(Ticks(1000000L)),
      Temporal(Ticks(86399999999L)),
    ),
    fixed_fixture_column(
      Time64(Nanosecond),
      Temporal(Ticks(1L)),
      Temporal(Ticks(86399999999999L)),
    ),
    fixed_fixture_column(
      Timestamp(Nanosecond, Some("Asia/Tokyo")),
      Temporal(Ticks(-9007199254740993L)),
      Temporal(Ticks(9223372036854775807L)),
    ),
    fixed_fixture_column(
      Timestamp(Millisecond, Some("")),
      Temporal(Ticks(-1000L)),
      Temporal(Ticks(1000L)),
    ),
    fixed_fixture_column(
      Duration(Microsecond),
      Temporal(Ticks(-9007199254740993L)),
      Temporal(Ticks(1L)),
    ),
    fixed_fixture_column(
      Interval(YearMonth),
      Temporal(Ticks(-18L)),
      Temporal(Ticks(820L)),
    ),
    fixed_fixture_column(
      Interval(DayTime),
      Temporal(DayTime(-3, 5)),
      Temporal(DayTime(8, -25)),
    ),
    fixed_fixture_column(
      Interval(MonthDayNano),
      Temporal(MonthDayNano(-3, 5, -9007199254740993L)),
      Temporal(MonthDayNano(8, -2, 1L)),
    ),
    fixed_fixture_column(
      FixedSizeBinary(3),
      ByteString(b"\x00\xffa"),
      ByteString(b"xyz"),
    ),
    fixed_fixture_column(FixedSizeBinary(0), ByteString(b""), ByteString(b"")),
  ]
  let names : ReadOnlyArray[String] = [
    "half", "single", "double", "decimal32", "decimal64", "decimal128", "decimal256",
    "date32", "date64", "time_s", "time_ms", "time_us", "time_ns", "zone", "no_zone",
    "duration", "months", "days_millis", "months_days_ns", "fixed3", "fixed0",
  ]
  let schema = @arrow.Schema::new(
    ReadOnlyArray::makei(columns.length(), i => {
      @arrow.Field::new(names[i], columns[i].data_type)
    }),
  )
  let batch = @arrow.RecordBatch::new(schema, columns)
  let batches : ReadOnlyArray[@arrow.RecordBatch] = [
    batch.slice(1L, 3L),
    batch.slice(2L, 0L),
  ]
  if file {
    @ipc.write_file(schema, batches)
  } else {
    @ipc.write_stream(schema, batches)
  }
}
