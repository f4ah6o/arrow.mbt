///|
fn little_endian_slots(
  width : Int32,
  values : ReadOnlyArray[Int64],
) -> @arrow.BufferView {
  byte_view(
    Bytes::makei(values.length() * width, i => {
      (values[i / width] >> (8 * (i % width))).to_byte()
    }),
  )
}

///|
fn test_slot(buffer : @arrow.BufferView, width : Int32, slot : Int64) -> Int64 {
  let mut value = 0L
  for i in 0..<width {
    let byte = buffer.get(slot.to_int() * width + i).unwrap()
    value = value | (byte.to_int().to_int64() << (8 * i))
  }
  value
}

///|
fn assert_array_slice(
  array : @arrow.ArrayData,
  offset : Int64,
  length : Int64,
) -> @arrow.ArrayData raise {
  let sliced = array.slice(offset, length)
  let rebuilt = @arrow.ArrayData::new(
    sliced.data_type,
    sliced.length,
    offset=sliced.offset,
    buffers=sliced.buffers,
    children=sliced.children,
    validity?=sliced.validity,
    dictionary?=sliced.dictionary,
  )
  assert_eq(rebuilt.offset, array.offset + offset)
  assert_eq(rebuilt.length, length)
  assert_true(physical_equal(sliced.children, array.children))
  for i in 0..<array.buffers.length() {
    assert_true(
      physical_equal(
        sliced.buffers[i].as_bytes_view().data(),
        array.buffers[i].as_bytes_view().data(),
      ),
    )
  }
  sliced
}

///|
fn test_byte(array : @arrow.ArrayData, index : Int64) -> Byte? {
  if index >= array.length || index < 0L {
    None
  } else {
    array.buffers[0].get((array.offset + index).to_int())
  }
}

///|
test "struct and fixed-size list keep child-local coordinates" {
  let child = @arrow.ArrayData::new(Integer(UInt8), 6L, offset=2L, buffers=[
    byte_view(b"__abcdef"),
  ])
  let field = @arrow.Field::new("item", child.data_type)
  let struct_array = @arrow.ArrayData::new(Struct([field]), 2L, offset=1L, children=[
    child,
  ])
  let sliced_struct = assert_array_slice(struct_array, 1L, 1L)
  assert_eq(sliced_struct.children[0].offset, 2L)
  assert_eq(
    test_byte(sliced_struct.children[0], sliced_struct.offset),
    Some(b'c'),
  )

  let list = @arrow.ArrayData::new(FixedSizeList(field, 2), 2L, offset=1L, children=[
    child,
  ])
  let sliced_list = assert_array_slice(list, 1L, 1L)
  assert_eq(sliced_list.children[0].offset, 2L)
  let first = sliced_list.offset * 2L
  assert_eq(test_byte(sliced_list.children[0], first), Some(b'e'))
  assert_eq(test_byte(sliced_list.children[0], first + 1L), Some(b'f'))
}

///|
test "List and LargeList offsets index the logical child extent" {
  let child = @arrow.ArrayData::new(Integer(UInt8), 4L, offset=2L, buffers=[
    byte_view(b"__abcd"),
  ])
  let field = @arrow.Field::new("item", child.data_type)
  let layouts : ReadOnlyArray[(@arrow.DataType, Int32)] = [
    (List(field), 4),
    (LargeList(field), 8),
  ]
  for layout in layouts {
    let (data_type, width) = layout
    let offsets = little_endian_slots(width, [-1L, 0L, 1L, 4L])
    let array = @arrow.ArrayData::new(
      data_type,
      2L,
      offset=1L,
      buffers=[offsets],
      children=[child],
    )
    let sliced = assert_array_slice(array, 1L, 1L)
    let first = test_slot(sliced.buffers[0], width, sliced.offset)
    let end = test_slot(sliced.buffers[0], width, sliced.offset + 1L)
    assert_eq((first, end), (1L, 4L))
    assert_eq(test_byte(sliced.children[0], first), Some(b'b'))
    assert_eq(test_byte(sliced.children[0], end - 1L), Some(b'd'))
    let outside = little_endian_slots(width, [-1L, 0L, 1L, 5L])
    assert_true(
      failure(() => {
        @arrow.ArrayData::new(data_type, 2L, offset=1L, buffers=[outside], children=[
          child,
        ])
      })
      is Some(Invalid(_)),
    )
  }
}

///|
test "ListView and LargeListView use parent-local offset and size slots" {
  let child = @arrow.ArrayData::new(Integer(UInt8), 4L, offset=2L, buffers=[
    byte_view(b"__abcd"),
  ])
  let field = @arrow.Field::new("item", child.data_type)
  let layouts : ReadOnlyArray[(@arrow.DataType, Int32)] = [
    (ListView(field), 4),
    (LargeListView(field), 8),
  ]
  for layout in layouts {
    let (data_type, width) = layout
    let offsets = little_endian_slots(width, [-1L, 3L, 1L])
    let sizes = little_endian_slots(width, [-1L, 1L, 2L])
    let array = @arrow.ArrayData::new(
      data_type,
      2L,
      offset=1L,
      buffers=[offsets, sizes],
      children=[child],
    )
    let sliced = assert_array_slice(array, 1L, 1L)
    let first = test_slot(sliced.buffers[0], width, sliced.offset)
    let size = test_slot(sliced.buffers[1], width, sliced.offset)
    assert_eq((first, size), (1L, 2L))
    assert_eq(test_byte(sliced.children[0], first), Some(b'b'))
    assert_eq(test_byte(sliced.children[0], first + size - 1L), Some(b'c'))
  }
}

///|
test "Map applies entries, key and value offsets at separate levels" {
  let key_type : @arrow.DataType = Integer(UInt8)
  let key = @arrow.Field::new("custom_key", key_type, nullable=false)
  let value = @arrow.Field::new("custom_value", key_type)
  let entries_type : @arrow.DataType = Struct([key, value])
  let entries_field = @arrow.Field::new(
    "custom_entries",
    entries_type,
    nullable=false,
  )
  let valid_keys = @arrow.Bitmap::new(byte_view(b"\x38"), 6L)
  let keys = @arrow.ArrayData::new(
    key_type,
    4L,
    offset=2L,
    buffers=[byte_view(b"__abcd")],
    validity=valid_keys,
  )
  let values = @arrow.ArrayData::new(key_type, 4L, offset=1L, buffers=[
    byte_view(b"_1234"),
  ])
  // The key's logical index zero is outside the entries view.
  assert_eq(keys.validity_view().unwrap().is_valid(0L), Some(false))
  let entries = @arrow.ArrayData::new(entries_type, 3L, offset=1L, children=[
    keys, values,
  ])
  let offsets = little_endian_slots(4, [-1L, 0L, 2L, 3L])
  let map = @arrow.ArrayData::new(
    Map(entries_field, false),
    2L,
    offset=1L,
    buffers=[offsets],
    children=[entries],
  )
  let sliced = assert_array_slice(map, 1L, 1L)
  let map_entries = sliced.data_type.children()[0]
  assert_eq(map_entries.name, "custom_entries")
  assert_eq(map_entries.data_type.children().map(field => field.name), [
    "custom_key", "custom_value",
  ])
  let entry_index = test_slot(sliced.buffers[0], 4, sliced.offset)
  assert_eq(entry_index, 2L)
  let selected = sliced.children[0]
  let child_index = selected.offset + entry_index
  assert_eq(test_byte(selected.children[0], child_index), Some(b'd'))
  assert_eq(test_byte(selected.children[1], child_index), Some(b'4'))
  let typed = @arrow.NestedArray::new(sliced)
  guard typed.get(0L) is Some(Elements(rows)) else {
    fail("expected map entries")
  }
  guard @arrow.NestedArray::new(rows).get(0L) is Some(Fields(pair)) else {
    fail("expected map key and value")
  }
  assert_eq(@arrow.PrimitiveArray::unsigned(pair[0]).get(0L), Some(100UL))
  assert_eq(@arrow.PrimitiveArray::unsigned(pair[1]).get(0L), Some(52UL))
}

///|
test "dense union offset is local to the child selected by type id" {
  let short = @arrow.ArrayData::new(Null, 2L, offset=1L)
  let child = @arrow.ArrayData::new(Integer(UInt8), 4L, offset=2L, buffers=[
    byte_view(b"__abcd"),
  ])
  let first = @arrow.Field::new("skip", short.data_type)
  let second = @arrow.Field::new("selected", child.data_type)
  let union = @arrow.ArrayData::new(
    Union(Dense, [23, 42], [first, second]),
    2L,
    offset=1L,
    buffers=[byte_view(b"?\x17*"), little_endian_slots(4, [-1L, 0L, 3L])],
    children=[short, child],
  )
  let sliced = assert_array_slice(union, 1L, 1L)
  assert_eq(test_slot(sliced.buffers[0], 1, sliced.offset), 42L)
  let index = test_slot(sliced.buffers[1], 4, sliced.offset)
  assert_eq(test_byte(sliced.children[1], index), Some(b'd'))
}

///|
test "dictionary indices are relative to the retained dictionary slice" {
  let values = @arrow.ArrayData::new(Integer(UInt8), 4L, offset=2L, buffers=[
    byte_view(b"__abcd"),
  ])
  let array = @arrow.ArrayData::new(
    Dictionary(UInt8, values.data_type, false),
    2L,
    offset=1L,
    buffers=[byte_view(b"\xff\x00\x03")],
    dictionary=values,
  )
  let sliced = assert_array_slice(array, 1L, 1L)
  let dictionary = sliced.dictionary.unwrap()
  assert_eq(dictionary.offset, 2L)
  assert_true(physical_equal(dictionary.buffers, values.buffers))
  let index = test_slot(sliced.buffers[0], 1, sliced.offset)
  assert_eq(test_byte(dictionary, index), Some(b'd'))
}

///|
test "run-end values use independent offsets in both run children" {
  let runs = @arrow.ArrayData::new(Integer(Int16), 2L, offset=1L, buffers=[
    little_endian_slots(2, [0L, 3L, 7L, 0L]),
  ])
  let values = @arrow.ArrayData::new(Integer(UInt8), 2L, offset=2L, buffers=[
    byte_view(b"__ab"),
  ])
  let field = @arrow.Field::new("value", values.data_type)
  let ree = @arrow.DataType::run_end_encoded(Int16, field)
  let array = @arrow.ArrayData::new(ree, 4L, offset=2L, children=[runs, values])
  let sliced = assert_array_slice(array, 1L, 2L)
  let ends = sliced.children[0]
  assert_eq(test_slot(ends.buffers[0], 2, ends.offset), sliced.offset)
  assert_true(test_slot(ends.buffers[0], 2, ends.offset + 1L) > sliced.offset)
  assert_eq(test_byte(sliced.children[1], 1L), Some(b'b'))
}

///|
test "run-end constructor uses standard field names and retains value metadata" {
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"k", value: Some(b"v"), },
  ]
  let values = @arrow.Field::new(
    "previous_name",
    Null,
    nullable=false,
    metadata~,
  )
  let ree = @arrow.DataType::run_end_encoded(Int16, values)
  assert_eq(ree.children().map(field => field.name), ["run_ends", "values"])
  assert_false(ree.children()[0].nullable)
  assert_false(ree.children()[1].nullable)
  assert_eq(ree.children()[1].metadata, metadata)
  assert_true(
    failure(() => @arrow.DataType::run_end_encoded(UInt16, values))
    is Some(Invalid(_)),
  )
}

///|
test "run-end bounds include empty arrays and empty slices for each integer width" {
  let layouts : ReadOnlyArray[(@arrow.IntegerType, Int32, Int64)] = [
    (Int16, 2, 32767L),
    (Int32, 4, 2147483647L),
    (Int64, 8, 9223372036854775807L),
  ]
  let field = @arrow.Field::new("values", Null)
  let empty_values = @arrow.ArrayData::new(Null, 0L)
  let one_value = @arrow.ArrayData::new(Null, 1L)
  for layout in layouts {
    let (integer, width, max_end) = layout
    let ree = @arrow.DataType::run_end_encoded(integer, field)
    let empty_runs = @arrow.ArrayData::new(Integer(integer), 0L, buffers=[
      byte_view(b""),
    ])
    let empty_children : ReadOnlyArray[@arrow.ArrayData] = [
      empty_runs, empty_values,
    ]
    let canonical_empty = @arrow.ArrayData::new(
      ree,
      0L,
      children=empty_children,
    )
    assert_eq(canonical_empty.offset, 0L)
    let empty = @arrow.ArrayData::new(
      ree,
      0L,
      offset=max_end,
      children=empty_children,
    )
    assert_eq(empty.offset, max_end)
    let overflow = failure(() => {
      @arrow.ArrayData::new(ree, 1L, offset=max_end, children=empty_children)
    })
    if integer == Int64 {
      assert_true(overflow is Some(LimitExceeded(_)))
    } else {
      assert_true(overflow is Some(Invalid(_)))
      assert_true(
        failure(() => {
          @arrow.ArrayData::new(
            ree,
            0L,
            offset=max_end + 1L,
            children=empty_children,
          )
        })
        is Some(Invalid(_)),
      )
    }
    assert_true(
      failure(() => @arrow.ArrayData::new(ree, 1L, children=empty_children))
      is Some(Invalid(_)),
    )

    let max_run = @arrow.ArrayData::new(Integer(integer), 1L, buffers=[
      little_endian_slots(width, [max_end]),
    ])
    let full = @arrow.ArrayData::new(ree, max_end, children=[max_run, one_value])
    assert_eq(assert_array_slice(full, max_end, 0L).offset, max_end)

    let run = @arrow.ArrayData::new(Integer(integer), 1L, buffers=[
      little_endian_slots(width, [7L]),
    ])
    let children : ReadOnlyArray[@arrow.ArrayData] = [run, one_value]
    let array = @arrow.ArrayData::new(ree, 7L, children~)
    assert_eq(assert_array_slice(array, 7L, 0L).offset, 7L)
    assert_true(
      failure(() => @arrow.ArrayData::new(ree, 0L, offset=8L, children~))
      is Some(Invalid(_)),
    )
  }
}

///|
test "nested typed access returns shared child views from the reviewed slices" {
  let bytes = b"__abcdef"
  let child = @arrow.ArrayData::new(Integer(UInt8), 6L, offset=2L, buffers=[
    byte_view(bytes),
  ])
  let field = @arrow.Field::new("item", child.data_type)
  let struct_array = @arrow.ArrayData::new(Struct([field]), 2L, offset=1L, children=[
    child,
  ])
  let struct_view = @arrow.NestedArray::new(struct_array).slice(1L, 1L)
  guard struct_view.get(0L) is Some(Fields(fields)) else {
    fail("expected struct fields")
  }
  assert_eq(@arrow.PrimitiveArray::unsigned(fields[0]).get(0L), Some(99UL))
  assert_true(
    physical_equal(fields[0].buffers[0].as_bytes_view().data(), bytes),
  )

  let lists = @arrow.ArrayData::new(FixedSizeList(field, 2), 2L, offset=1L, children=[
    child,
  ])
  guard @arrow.NestedArray::new(lists).slice(1L, 1L).get(0L)
    is Some(Elements(items)) else {
    fail("expected list items")
  }
  assert_eq(items.offset, 6L)
  assert_eq(@arrow.PrimitiveArray::unsigned(items).get(0L), Some(101UL))

  let list_view = @arrow.ArrayData::new(
    ListView(field),
    2L,
    offset=1L,
    buffers=[
      little_endian_slots(4, [-1L, 3L, 1L]),
      little_endian_slots(4, [-1L, 1L, 2L]),
    ],
    children=[child],
  )
  guard @arrow.NestedArray::new(list_view).slice(1L, 1L).get(0L)
    is Some(Elements(view_items)) else {
    fail("expected list-view items")
  }
  assert_eq(view_items.offset, 3L)
  assert_eq(view_items.length, 2L)

  let union = @arrow.ArrayData::new(
    Union(Dense, [42], [field]),
    1L,
    offset=1L,
    buffers=[byte_view(b"?*"), little_endian_slots(4, [-1L, 3L])],
    children=[child],
  )
  guard @arrow.NestedArray::new(union).get(0L) is Some(Selected(0, entry)) else {
    fail("expected union child")
  }
  assert_eq(@arrow.PrimitiveArray::unsigned(entry).get(0L), Some(100UL))

  let dictionary = @arrow.ArrayData::new(
    Dictionary(UInt8, child.data_type, false),
    1L,
    offset=1L,
    buffers=[byte_view(b"\xff\x03")],
    dictionary=child,
  )
  guard @arrow.NestedArray::new(dictionary).get(0L) is Some(Value(entry)) else {
    fail("expected dictionary value")
  }
  assert_eq(@arrow.PrimitiveArray::unsigned(entry).get(0L), Some(100UL))

  let runs = @arrow.ArrayData::new(Integer(Int16), 2L, offset=1L, buffers=[
    little_endian_slots(2, [0L, 3L, 7L]),
  ])
  let ree = @arrow.ArrayData::new(
    @arrow.DataType::run_end_encoded(Int16, field),
    4L,
    offset=2L,
    children=[runs, child.slice(0L, 2L)],
  )
  guard @arrow.NestedArray::new(ree).slice(1L, 2L).get(0L) is Some(Value(entry)) else {
    fail("expected run value")
  }
  assert_eq(@arrow.PrimitiveArray::unsigned(entry).get(0L), Some(98UL))
}
