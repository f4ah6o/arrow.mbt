///|
test "encoded nulls keep the parent validity independent after slicing" {
  let strings = build_typed(Utf8, [
    Some(Text("prefix")),
    Some(Text("first")),
    Some(Text("second")),
    None,
  ]).slice(1L, 3L)
  let indices = little_endian_slots(1, [-1L, 1L, 2L])
  let dictionary = @arrow.ArrayData::new(
    Dictionary(Int8, Utf8, false),
    2L,
    offset=1L,
    buffers=[indices],
    dictionary=strings,
  )
  let field = @arrow.Field::new("selection", Utf8)
  let sparse = @arrow.ArrayData::new(
    Union(Sparse, [42], [field]),
    2L,
    offset=1L,
    buffers=[byte_view(b"?**")],
    children=[strings],
  )
  let dense = @arrow.ArrayData::new(
    Union(Dense, [42], [field]),
    2L,
    offset=1L,
    buffers=[byte_view(b"?**"), little_endian_slots(4, [-1L, 1L, 2L])],
    children=[strings],
  )
  let runs = @arrow.ArrayData::new(Integer(Int16), 2L, offset=1L, buffers=[
    little_endian_slots(2, [0L, 2L, 3L]),
  ])
  let ree_type = @arrow.DataType::run_end_encoded(Int16, field)
  let ree = @arrow.ArrayData::new(ree_type, 2L, offset=1L, children=[
    runs,
    strings.slice(1L, 2L),
  ])
  let encoded : ReadOnlyArray[@arrow.ArrayData] = [
    dictionary, sparse, dense, ree,
  ]
  for array in encoded {
    assert_false(array.is_physically_null(1L))
    assert_false(array.is_logically_null(0L))
    assert_true(array.is_logically_null(1L))
    let sliced = array.slice(1L, 1L)
    assert_false(sliced.is_physically_null(0L))
    assert_true(sliced.is_logically_null(0L))
    assert_true(failure(() => sliced.is_logically_null(1L)) is Some(Invalid(_)))
    assert_true(
      failure(() => sliced.is_physically_null(-1L)) is Some(Invalid(_)),
    )

    let required = @arrow.Field::new("encoded", array.data_type, nullable=false)
    let schema = @arrow.Schema::new([required])
    let batch = @arrow.RecordBatch::new(schema, [array])
    assert_true(failure(() => batch.validate_full()) is Some(Invalid(_)))
    batch.slice(0L, 1L).validate_full()
    let optional = @arrow.Field::new("encoded", array.data_type)
    @arrow.RecordBatch::new(@arrow.Schema::new([optional]), [array]).validate_full()
  }

  // The dictionary can itself contain encoded values. Null indices are
  // handled before touching their storage.
  let validity = @arrow.Bitmap::new(byte_view(b"\x02"), 3L)
  let indirect = @arrow.ArrayData::new(
    Dictionary(Int8, dense.data_type, false),
    2L,
    offset=1L,
    buffers=[little_endian_slots(1, [-1L, 1L, -1L])],
    dictionary=dense,
    validity~,
  )
  assert_false(indirect.is_physically_null(0L))
  assert_true(indirect.is_logically_null(0L))
  assert_true(indirect.is_physically_null(1L))
  assert_true(indirect.is_logically_null(1L))
  let required = @arrow.Field::new(
    "indirect",
    indirect.data_type,
    nullable=false,
  )
  assert_true(
    failure(() => {
      @arrow.RecordBatch::new(@arrow.Schema::new([required]), [indirect])
    })
    is Some(Invalid(_)),
  )
}

///|
test "ordinary parent validity is distinct from nullable list and struct members" {
  let nulls = @arrow.ArrayData::new(Null, 2L, offset=1L)
  assert_true(nulls.is_physically_null(0L))
  assert_true(nulls.is_logically_null(0L))
  let child_field = @arrow.Field::new("member", Null)
  let list = @arrow.ArrayData::new(
    List(child_field),
    1L,
    buffers=[little_endian_slots(4, [0L, 2L])],
    children=[nulls],
  )
  let struct_array = @arrow.ArrayData::new(
    Struct([child_field]),
    1L,
    offset=1L,
    children=[nulls],
  )
  for array in [list, struct_array] {
    assert_false(array.is_logically_null(0L))
    let required = @arrow.Field::new(
      "container",
      array.data_type,
      nullable=false,
    )
    @arrow.RecordBatch::new(@arrow.Schema::new([required]), [array]).validate_full()
  }
}

///|
test "full verification covers retained child views and ignores null leaf slots" {
  let offsets = little_endian_slots(4, [0L, 1L, 2L])
  let values = byte_view(b"\xffa")
  let text = @arrow.ArrayData::new(Utf8, 2L, buffers=[offsets, values])
  let child_field = @arrow.Field::new("member", Utf8)
  let good_leaf = text.slice(1L, 1L)
  good_leaf.validate_full()
  let retained_list = @arrow.ArrayData::new(
    List(child_field),
    1L,
    buffers=[little_endian_slots(4, [1L, 2L])],
    children=[text],
  )
  let retained_struct = @arrow.ArrayData::new(
    Struct([child_field]),
    1L,
    offset=1L,
    children=[text],
  )
  let dictionary = @arrow.ArrayData::new(
    Dictionary(Int8, Utf8, false),
    1L,
    buffers=[byte_view(b"\x01")],
    dictionary=text,
  )
  let runs = @arrow.ArrayData::new(Integer(Int16), 2L, buffers=[
    little_endian_slots(2, [1L, 2L]),
  ])
  let ree = @arrow.ArrayData::new(
    @arrow.DataType::run_end_encoded(Int16, child_field),
    1L,
    offset=1L,
    children=[runs, text],
  )
  let nested = @arrow.NestedArray::new(retained_list)
  guard nested.get(0L) is Some(Elements(selected)) else {
    fail("expected a list")
  }
  assert_eq(@arrow.StringArray::new(selected).get(0L), Some("a"))
  assert_true(
    physical_equal(
      selected.buffers[1].as_bytes_view().data(),
      values.as_bytes_view().data(),
    ),
  )
  for array in [retained_list, retained_struct, dictionary, ree] {
    assert_true(failure(() => array.validate_full()) is Some(Invalid(_)))
    let field = @arrow.Field::new("container", array.data_type)
    let batch = @arrow.RecordBatch::new(@arrow.Schema::new([field]), [array])
    assert_true(failure(() => batch.validate_full()) is Some(Invalid(_)))
  }
  let validity = @arrow.Bitmap::new(byte_view(b"\x02"), 2L)
  let masked = @arrow.ArrayData::new(Utf8, 2L, validity~, buffers=[
    offsets, values,
  ])
  masked.validate_full()
}

///|
test "full verification checks numeric and temporal logical ranges" {
  let decimal = @arrow.ArrayData::new(Decimal(Decimal32, 3, 0), 1L, buffers=[
    little_endian_slots(4, [1000L]),
  ])
  let date = @arrow.ArrayData::new(Date64, 1L, buffers=[
    little_endian_slots(8, [1L]),
  ])
  let time32 = @arrow.ArrayData::new(Time32(Second), 1L, buffers=[
    little_endian_slots(4, [86400L]),
  ])
  let time64 = @arrow.ArrayData::new(Time64(Nanosecond), 1L, buffers=[
    little_endian_slots(8, [-1L]),
  ])
  for array in [decimal, date, time32, time64] {
    assert_true(failure(() => array.validate_full()) is Some(Invalid(_)))
  }
}

///|
test "non-nullable REE full validation checks runs instead of expanding rows" {
  let values = build_typed(Utf8, [Some(Text("one run"))])
  let ends = @arrow.ArrayData::new(Integer(Int64), 1L, buffers=[
    little_endian_slots(8, [9223372036854775807L]),
  ])
  let value_field = @arrow.Field::new("value", Utf8)
  let data = @arrow.ArrayData::new(
    @arrow.DataType::run_end_encoded(Int64, value_field),
    9223372036854775807L,
    children=[ends, values],
  )
  let required = @arrow.Field::new("encoded", data.data_type, nullable=false)
  @arrow.RecordBatch::new(@arrow.Schema::new([required]), [data]).validate_full()
}
