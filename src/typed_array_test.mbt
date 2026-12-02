///|
fn build_typed(
  data_type : @arrow.DataType,
  values : ReadOnlyArray[@arrow.Scalar?],
) -> @arrow.ArrayData raise @arrow.ArrowError {
  let builder = @arrow.ArrayBuilder::new(data_type)
  for value in values {
    builder.append(value)
  }
  builder.finish()
}

///|
test "primitive builders preserve signed and unsigned boundaries, nulls, and snapshots" {
  let builder = @arrow.ArrayBuilder::new(Integer(UInt64))
  builder.append(Some(Unsigned(18446744073709551615UL)))
  builder.append(None)
  builder.append(Some(Unsigned(0UL)))
  assert_true(
    failure(() => builder.append(Some(Signed(-1L)))) is Some(Invalid(_)),
  )
  assert_eq(builder.length(), 3)
  let array = @arrow.PrimitiveArray::unsigned(builder.finish())
  builder.append(Some(Unsigned(1UL)))
  assert_eq(array.data.length, 3L)
  assert_eq(array.get(0L), Some(18446744073709551615UL))
  assert_eq(array.get(1L), None)
  assert_eq(array.get(2L), Some(0UL))
  assert_true(failure(() => array.get(3L)) is Some(Invalid(_)))
  let sliced = array.slice(1L, 2L)
  assert_true(
    physical_equal(
      array.data.buffers[0].as_bytes_view().data(),
      sliced.data.buffers[0].as_bytes_view().data(),
    ),
  )
  let signed = @arrow.PrimitiveArray::signed(
    build_typed(Integer(Int64), [
      Some(Signed(-9223372036854775808L)),
      Some(Signed(9223372036854775807L)),
    ]),
  )
  assert_eq(signed.get(0L), Some(-9223372036854775808L))
  assert_eq(signed.get(1L), Some(9223372036854775807L))
  let int8 = @arrow.ArrayBuilder::new(Integer(Int8))
  assert_true(
    failure(() => int8.append(Some(Signed(-129L)))) is Some(Invalid(_)),
  )
  assert_eq(int8.length(), 0)
}

///|
test "floating-point and Boolean views keep bits and distinguish NULL from defaults" {
  let halves = build_typed(FloatingPoint(Half), [
    Some(Float16Bits(0x8000)),
    Some(Float16Bits(0x0001)),
    Some(Float16Bits(0x3e00)),
  ])
  let half = @arrow.PrimitiveArray::float16(halves)
  assert_eq(half.get(0L).unwrap().reinterpret_as_uint(), 0x80000000U)
  assert_eq(half.get(1L).unwrap().reinterpret_as_uint(), 0x33800000U)
  assert_eq(half.get(2L).unwrap(), 1.5F)
  assert_eq(@arrow.PrimitiveArray::float16_bits(halves).get(0L), Some(0x8000))
  let floats = @arrow.PrimitiveArray::float64(
    build_typed(FloatingPoint(Double), [
      Some(Float64(-0.0)),
      None,
      Some(Float64(0.0)),
    ]),
  )
  assert_eq(
    floats.get(0L).unwrap().reinterpret_as_uint64(),
    0x8000000000000000UL,
  )
  assert_eq(floats.get(1L), None)
  assert_eq(floats.get(2L).unwrap().reinterpret_as_uint64(), 0UL)

  let array = @arrow.PrimitiveArray::boolean(
    build_typed(Boolean, [
      None,
      Some(Boolean(false)),
      Some(Boolean(true)),
      None,
      None,
      None,
      None,
      None,
      Some(Boolean(true)),
    ]),
  )
  assert_eq(array.get(0L), None)
  assert_eq(array.get(1L), Some(false))
  assert_eq(array.get(2L), Some(true))
  assert_eq(array.slice(8L, 1L).get(0L), Some(true))
  let builder = @arrow.ArrayBuilder::new(Boolean)
  builder.append(Some(Boolean(false)))
  let before = builder.finish()
  builder.append(Some(Boolean(true)))
  assert_eq(before.buffers[0].as_bytes_view(), b"\x00"[:])
  assert_eq(builder.finish().buffers[0].as_bytes_view(), b"\x02"[:])
}

///|
test "binary views share storage and UTF-8 decoding rejects malformed payloads" {
  let data = build_typed(BinaryView, [
    None,
    Some(ByteString(b"")),
    Some(ByteString(b"abc")),
    Some(ByteString(b"abcdefghijklmnop")),
  ])
  let binary = @arrow.BinaryArray::new(data)
  assert_true(binary.get(0L) is None)
  assert_eq(binary.get(1L).unwrap().length, 0)
  let inline = binary.get(2L).unwrap()
  let external = binary.get(3L).unwrap()
  assert_eq(inline.as_bytes_view(), b"abc"[:])
  assert_true(
    physical_equal(
      inline.as_bytes_view().data(),
      data.buffers[0].as_bytes_view().data(),
    ),
  )
  assert_true(
    physical_equal(
      external.as_bytes_view().data(),
      data.buffers[1].as_bytes_view().data(),
    ),
  )
  let strings = @arrow.StringArray::new(
    build_typed(LargeUtf8, [Some(Text("日本語")), None, Some(Text(""))]),
  )
  assert_eq(strings.get(0L), Some("日本語"))
  assert_eq(strings.get(1L), None)
  assert_eq(strings.slice(2L, 1L).get(0L), Some(""))
  let malformed = @arrow.ArrayData::new(Utf8, 1L, buffers=[
    little_endian_slots(4, [0L, 1L]),
    byte_view(b"\xff"),
  ])
  let text = @arrow.StringArray::new(malformed)
  assert_true(failure(() => text.get(0L)) is Some(Invalid(_)))
  assert_true(failure(() => text.validate()) is Some(Invalid(_)))
}

///|
test "decimal builders and accessors keep fixed-width two's-complement precision" {
  let number = -123456789012345678901234567890123456789012345678N
  let decimals = @arrow.ArrayBuilder::new(Decimal(Decimal256, 60, -2))
  decimals.append(Some(Decimal(number)))
  decimals.append(None)
  let view = @arrow.DecimalArray::new(decimals.finish())
  assert_eq(view.get(0L).unwrap().unscaled, number)
  assert_eq(view.get(0L).unwrap().scale, -2)
  assert_true(view.get(1L) is None)
  let small = @arrow.ArrayBuilder::new(Decimal(Decimal32, 3, 1))
  assert_true(
    failure(() => small.append(Some(Decimal(BigInt::from_int(1000)))))
    is Some(Invalid(_)),
  )
  let raw = @arrow.ArrayData::new(Decimal(Decimal32, 3, 1), 1L, buffers=[
    little_endian_slots(4, [1000L]),
  ])
  assert_true(
    failure(() => @arrow.DecimalArray::new(raw).validate()) is Some(Invalid(_)),
  )
}

///|
test "temporal arrays keep exact units and validate day bounds" {
  let timestamps = @arrow.TemporalArray::new(
    build_typed(Timestamp(Nanosecond, Some("UTC")), [
      Some(Temporal(Ticks(9223372036854775807L))),
      None,
    ]),
  )
  assert_eq(timestamps.get(0L), Some(Ticks(9223372036854775807L)))
  assert_eq(timestamps.get(1L), None)
  let duration = @arrow.TemporalArray::new(
    build_typed(Duration(Microsecond), [Some(Temporal(Ticks(-1L)))]),
  )
  assert_eq(duration.get(0L), Some(Ticks(-1L)))
  let interval = @arrow.TemporalArray::new(
    build_typed(Interval(MonthDayNano), [
      Some(Temporal(MonthDayNano(-3, 5, -9007199254740993L))),
    ]),
  )
  assert_eq(interval.get(0L), Some(MonthDayNano(-3, 5, -9007199254740993L)))
  let bad = @arrow.ArrayData::new(Date64, 1L, buffers=[
    little_endian_slots(8, [1L]),
  ])
  assert_true(
    failure(() => @arrow.TemporalArray::new(bad).validate()) is Some(Invalid(_)),
  )
  let time = @arrow.ArrayBuilder::new(Time32(Second))
  assert_true(
    failure(() => time.append(Some(Temporal(Ticks(86400L)))))
    is Some(Invalid(_)),
  )
}

///|
test "record batches enforce ordered fields, lengths and top-level nullability" {
  let a = build_typed(Integer(Int64), [Some(Signed(0L)), Some(Signed(10L))])
  let b = build_typed(Utf8, [None, Some(Text("x"))])
  let first = @arrow.Field::new("same", a.data_type, nullable=false)
  let second = @arrow.Field::new("same", b.data_type)
  let schema = @arrow.Schema::new([first, second])
  let batch = @arrow.RecordBatch::new(schema, [a, b])
  assert_eq(batch.num_rows, 2L)
  assert_true(
    failure(() => @arrow.RecordBatch::new(schema, [b, a])) is Some(Invalid(_)),
  )
  assert_true(
    failure(() => @arrow.RecordBatch::new(schema, [a, b], num_rows=1L))
    is Some(Invalid(_)),
  )
  let required = @arrow.Field::new("same", b.data_type, nullable=false)
  assert_true(
    failure(() => @arrow.RecordBatch::new(@arrow.Schema::new([required]), [b]))
    is Some(Invalid(_)),
  )
  let slice = batch.slice(1L, 1L)
  assert_eq(
    @arrow.PrimitiveArray::signed(slice.column(0).unwrap()).get(0L),
    Some(10L),
  )
  assert_eq(
    @arrow.StringArray::new(slice.column(1).unwrap()).get(0L),
    Some("x"),
  )
  assert_true(
    physical_equal(
      a.buffers[0].as_bytes_view().data(),
      slice.columns[0].buffers[0].as_bytes_view().data(),
    ),
  )
  assert_eq(
    @arrow.RecordBatch::new(@arrow.Schema::new([]), [], num_rows=5L).slice(
      4L, 1L,
    ).num_rows,
    1L,
  )
}

///|
test "property: signed array builder and sliced getter match exact model values" {
  @qc.check(
    (values : Array[(Int64, Bool)]) => {
      let builder = @arrow.ArrayBuilder::new(Integer(Int64))
      for pair in values {
        builder.append(if pair.1 { Some(Signed(pair.0)) } else { None })
      }
      let array = @arrow.PrimitiveArray::signed(builder.finish())
      let start = values.length() / 2
      let sliced = array.slice(
        start.to_int64(),
        (values.length() - start).to_int64(),
      )
      for i in start..<values.length() {
        let expected = if values[i].1 { Some(values[i].0) } else { None }
        if sliced.get((i - start).to_int64()) != expected {
          return false
        }
      }
      true
    },
    count=300U,
    seed=20261205UL,
  )
}

///|
test "property: unsigned full-width integers including nulls survive building" {
  @qc.check(
    (sample : (UInt64, UInt64, Bool)) => {
      let (a, b, present) = sample
      let data = build_typed(Integer(UInt64), [
        Some(Unsigned(a)),
        if present {
          Some(Unsigned(b))
        } else {
          None
        },
      ])
      let view = @arrow.PrimitiveArray::unsigned(data)
      view.get(0L) == Some(a) &&
      view.get(1L) == (if present { Some(b) } else { None })
    },
    count=300U,
    seed=20261206UL,
  )
}
