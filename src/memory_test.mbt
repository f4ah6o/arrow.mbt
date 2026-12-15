///|
fn[T] failure(
  operation : () -> T raise @arrow.ArrowError,
) -> @arrow.ArrowError? {
  try {
    ignore(operation())
    None
  } catch {
    error => Some(error)
  }
}

///|
test "byte views retain the exact backing bytes, including empty end slices" {
  let bytes = b"abcdef"
  let all = @arrow.Buffer::new(bytes).view()
  let part = all.slice(1, 4).slice(2, 2)
  assert_eq(part.offset, 3)
  assert_eq(part.as_bytes_view(), b"de"[:])
  assert_true(physical_equal(part.as_bytes_view().data(), bytes))
  let empty = part.slice(2, 0)
  assert_eq(empty.offset, 5)
  assert_eq(empty.length, 0)
  assert_true(physical_equal(empty.as_bytes_view().data(), bytes))
  assert_eq(part.get(-1), None)
  assert_eq(part.get(2), None)
  assert_true(failure(() => all.slice(-1, 1)) is Some(Invalid(_)))
  assert_true(failure(() => all.slice(1, -1)) is Some(Invalid(_)))
  assert_true(
    failure(() => all.slice(2147483647, 2147483647)) is Some(Invalid(_)),
  )
}

///|
test "bitmap uses LSB-first numbering across byte and slice boundaries" {
  let bytes = b"\x80\x01\x00"
  let bits = @arrow.Bitmap::new(
    @arrow.Buffer::new(bytes).view(),
    10L,
    bit_offset=6L,
  )
  assert_eq(bits.get(0L), Some(false))
  assert_eq(bits.get(1L), Some(true))
  assert_eq(bits.get(2L), Some(true))
  assert_eq(bits.get(3L), Some(false))
  assert_eq(bits.get(10L), None)
  let sliced = bits.slice(1L, 2L)
  assert_eq(sliced.bit_offset, 7L)
  assert_eq(sliced.get(0L), Some(true))
  assert_eq(sliced.get(1L), Some(true))
  assert_true(physical_equal(sliced.buffer().as_bytes_view().data(), bytes))
  let validity = @arrow.ValidityBitmap::from_bitmap(bits).slice(2L, 2L)
  assert_eq(validity.is_valid(0L), Some(true))
  assert_eq(validity.is_valid(1L), Some(false))
  let all_valid = @arrow.ValidityBitmap::all_valid(9223372036854775807L)
  assert_eq(all_valid.slice(9223372036854775806L, 1L).is_valid(0L), Some(true))
  assert_eq(all_valid.is_valid(9223372036854775807L), None)
  assert_true(
    failure(() => all_valid.slice(9223372036854775807L, 1L))
    is Some(LimitExceeded(_)),
  )
  assert_true(
    failure(() => @arrow.ValidityBitmap::all_valid(-1L)) is Some(Invalid(_)),
  )
  assert_true(
    failure(() => {
      @arrow.Bitmap::new(@arrow.Buffer::new(bytes).view(), 24L, bit_offset=1L)
    })
    is Some(Invalid(_)),
  )
}

///|
test "schema retains duplicate names, nested fields and ordered metadata" {
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"key", value: Some(b"first"), },
    { key: b"key", value: Some(b""), },
    { key: b"", value: None, },
  ]
  let item = @arrow.Field::new(
    "custom_item",
    Integer(UInt64),
    nullable=false,
    metadata~,
  )
  let list = @arrow.Field::new("repeat", List(item))
  let binary = @arrow.Field::new("repeat", Binary)
  let schema = @arrow.Schema::new([list, binary], metadata~)
  assert_eq(schema.fields.map(field => field.name), ["repeat", "repeat"])
  assert_eq(schema.metadata, metadata)
  assert_eq(schema.fields[0].data_type.children()[0].metadata, metadata)
  assert_false(schema.fields[0].data_type.children()[0].nullable)
  assert_true(
    failure(() => @arrow.Field::new("time", Time32(Nanosecond)))
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => @arrow.Field::new("decimal", Decimal(Decimal32, 10, 0)))
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => {
      @arrow.Field::new("union", Union(Sparse, [0, 0], [item, item]))
    })
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => @arrow.Field::new("run", RunEndEncoded(item, item)))
    is Some(Invalid(_)),
  )
}

///|
fn byte_view(bytes : Bytes) -> @arrow.BufferView {
  @arrow.Buffer::new(bytes).view()
}

///|
test "array slices share buffers and apply the logical validity offset" {
  let bytes = b"\x01\x00\x00\x00\x02\x00\x00\x00\x03\x00\x00\x00"
  let validity = @arrow.Bitmap::new(byte_view(b"\x05"), 3L)
  let array = @arrow.ArrayData::new(
    Integer(Int32),
    2L,
    offset=1L,
    buffers=[byte_view(bytes)],
    validity~,
  )
  let result = array.slice(1L, 1L)
  assert_eq(result.offset, 2L)
  assert_eq(result.validity_view().unwrap().is_valid(0L), Some(true))
  assert_eq(array.validity_view().unwrap().is_valid(0L), Some(false))
  assert_true(physical_equal(result.buffers[0].as_bytes_view().data(), bytes))
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(Integer(Int64), 2L, buffers=[byte_view(bytes)])
    })
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(
        Integer(Int32),
        4L,
        buffers=[byte_view(bytes)],
        validity~,
      )
    })
    is Some(Invalid(_)),
  )
}

///|
test "array range and fixed-size child multiplication are checked before arithmetic" {
  let unset = @arrow.ArrayData::new(Null, 9223372036854775807L)
  assert_eq(unset.slice(9223372036854775807L, 0L).length, 0L)
  assert_true(
    failure(() => @arrow.ArrayData::new(Null, 2L, offset=9223372036854775806L))
    is Some(LimitExceeded(_)),
  )
  assert_true(
    failure(() => @arrow.ArrayData::new(Null, -1L)) is Some(Invalid(_)),
  )
  let field = @arrow.Field::new("item", Null)
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(FixedSizeList(field, 2), 9223372036854775807L, children=[
        unset,
      ])
    })
    is Some(LimitExceeded(_)),
  )
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(LargeBinary, 9223372036854775807L, buffers=[
        byte_view(b""),
        byte_view(b""),
      ])
    })
    is Some(LimitExceeded(_)),
  )
}

///|
test "binary and list offsets are bounded, signed and monotonic" {
  let offsets = byte_view(b"\x00\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00")
  let bad = byte_view(b"\x00\x00\x00\x00\x03\x00\x00\x00\x01\x00\x00\x00")
  let data = byte_view(b"abc")
  let binary = @arrow.ArrayData::new(Binary, 2L, buffers=[offsets, data])
  assert_eq(binary.slice(1L, 1L).offset, 1L)
  assert_true(
    failure(() => @arrow.ArrayData::new(Binary, 2L, buffers=[bad, data]))
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(Binary, 2L, buffers=[offsets, byte_view(b"ab")])
    })
    is Some(Invalid(_)),
  )
  let child = @arrow.ArrayData::new(Null, 3L)
  let field = @arrow.Field::new("items", Null)
  let list = @arrow.ArrayData::new(List(field), 2L, buffers=[offsets], children=[
    child,
  ])
  assert_eq(list.children[0].length, 3L)
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(List(field), 2L, buffers=[offsets], children=[
        binary,
      ])
    })
    is Some(Invalid(_)),
  )
}

///|
test "dictionary, dense union and run-end contents are range-checked" {
  let values = @arrow.ArrayData::new(Null, 2L)
  let field = @arrow.Field::new("value", Null)
  let dictionary : @arrow.DataType = Dictionary(Int8, Null, false)
  let good = @arrow.ArrayData::new(dictionary, 2L, dictionary=values, buffers=[
    byte_view(b"\x01\x00"),
  ])
  assert_eq(good.dictionary.unwrap().length, 2L)
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(dictionary, 1L, dictionary=values, buffers=[
        byte_view(b"\xff"),
      ])
    })
    is Some(Invalid(_)),
  )
  let union : @arrow.DataType = Union(Dense, [42], [field])
  let good_union = @arrow.ArrayData::new(
    union,
    1L,
    buffers=[byte_view(b"*"), byte_view(b"\x01\x00\x00\x00")],
    children=[values],
  )
  assert_true(good_union.validity_view() is None)
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(
        union,
        1L,
        buffers=[byte_view(b"?"), byte_view(b"\x00\x00\x00\x00")],
        children=[values],
      )
    })
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(
        union,
        2L,
        buffers=[
          byte_view(b"**"),
          byte_view(b"\x01\x00\x00\x00\x00\x00\x00\x00"),
        ],
        children=[values],
      )
    })
    is Some(Invalid(_)),
  )
  let ree_type = @arrow.DataType::run_end_encoded(Int16, field)
  let run_ends = @arrow.ArrayData::new(Integer(Int16), 2L, buffers=[
    byte_view(b"\x02\x00\x04\x00"),
  ])
  let ree = @arrow.ArrayData::new(ree_type, 4L, children=[run_ends, values])
  assert_eq(ree.slice(3L, 1L).length, 1L)
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(ree_type, 5L, children=[run_ends, values])
    })
    is Some(Invalid(_)),
  )
}

///|
test "binary view validates variadic references and long-value prefixes" {
  let data = byte_view(b"abcdefghijklm")
  let reference = byte_view(
    b"\x0d\x00\x00\x00abcd\x00\x00\x00\x00\x00\x00\x00\x00",
  )
  let array = @arrow.ArrayData::new(BinaryView, 1L, buffers=[reference, data])
  assert_eq(array.length, 1L)
  assert_true(
    failure(() => @arrow.ArrayData::new(BinaryView, 1L, buffers=[reference]))
    is Some(Invalid(_)),
  )
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(BinaryView, 1L, buffers=[
        reference,
        byte_view(b"xbcdefghijklm"),
      ])
    })
    is Some(Invalid(_)),
  )
}

///|
test "property: nested byte slices equal the reference range and share storage" {
  @qc.check(
    (sample : (Array[Byte], Int32, Int32, Int32, Int32)) => {
      let (values, a, b, c, d) = sample
      let bytes = Bytes::from_array(values[:])
      let limit = bytes.length()
      let start = (a.reinterpret_as_uint() % (limit + 1).reinterpret_as_uint()).reinterpret_as_int()
      let length = (b.reinterpret_as_uint() %
      (limit - start + 1).reinterpret_as_uint()).reinterpret_as_int()
      let sub_start = (c.reinterpret_as_uint() %
      (length + 1).reinterpret_as_uint()).reinterpret_as_int()
      let sub_length = (d.reinterpret_as_uint() %
      (length - sub_start + 1).reinterpret_as_uint()).reinterpret_as_int()
      let view = byte_view(bytes)
        .slice(start, length)
        .slice(sub_start, sub_length)
      view.as_bytes_view() ==
      bytes.exact_view(
        start=start + sub_start,
        end=start + sub_start + sub_length,
      ) &&
      physical_equal(view.as_bytes_view().data(), bytes)
    },
    count=300U,
    seed=20261202UL,
  )
}

///|
test "property: bitmap slices agree with indexing individual byte bits" {
  @qc.check(
    (sample : (Array[Byte], Int32, Int32)) => {
      let (values, a, b) = sample
      let bytes = Bytes::from_array(values[:])
      let limit = bytes.length() * 8
      let start = (a.reinterpret_as_uint() % (limit + 1).reinterpret_as_uint()).reinterpret_as_int()
      let length = (b.reinterpret_as_uint() %
      (limit - start + 1).reinterpret_as_uint()).reinterpret_as_int()
      let bitmap = @arrow.Bitmap::new(byte_view(bytes), limit.to_int64()).slice(
        start.to_int64(),
        length.to_int64(),
      )
      for i in 0..<length {
        let absolute = start + i
        let bit = (values[absolute / 8].to_int() >> (absolute % 8)) & 1
        if bitmap.get(i.to_int64()) != Some(bit == 1) {
          return false
        }
      }
      physical_equal(bitmap.buffer().as_bytes_view().data(), bytes)
    },
    count=300U,
    seed=20261203UL,
  )
}

///|
test "empty variable arrays accept empty buffers and list-view spans are checked" {
  let empty = byte_view(b"")
  let binary = @arrow.ArrayData::new(Utf8, 0L, buffers=[empty, empty])
  assert_eq(binary.length, 0L)
  let child = @arrow.ArrayData::new(Null, 3L)
  let field = @arrow.Field::new("items", Null)
  let sizes = byte_view(b"\x01\x00\x00\x00\x02\x00\x00\x00")
  let offsets = byte_view(b"\x02\x00\x00\x00\x00\x00\x00\x00")
  let list = @arrow.ArrayData::new(
    ListView(field),
    2L,
    buffers=[offsets, sizes],
    children=[child],
  )
  assert_eq(list.length, 2L)
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(ListView(field), 2L, buffers=[offsets, offsets], children=[
        child,
      ])
    })
    is Some(Invalid(_)),
  )
}

///|
test "map entries and keys contain no nulls" {
  let key_type : @arrow.DataType = Integer(Int8)
  let key_field = @arrow.Field::new("custom_key", key_type, nullable=false)
  let value_field = @arrow.Field::new("custom_value", Null)
  let entries_type : @arrow.DataType = Struct([key_field, value_field])
  let entries_field = @arrow.Field::new(
    "custom_entries",
    entries_type,
    nullable=false,
  )
  let validity = @arrow.Bitmap::new(byte_view(b"\x00"), 1L)
  let keys = @arrow.ArrayData::new(
    key_type,
    1L,
    buffers=[byte_view(b"\x01")],
    validity~,
  )
  let values = @arrow.ArrayData::new(Null, 1L)
  let entries = @arrow.ArrayData::new(entries_type, 1L, children=[keys, values])
  let offsets = byte_view(b"\x00\x00\x00\x00\x01\x00\x00\x00")
  assert_true(
    failure(() => {
      @arrow.ArrayData::new(Map(entries_field, false), 1L, buffers=[offsets], children=[
        entries,
      ])
    })
    is Some(Invalid(_)),
  )
}

///|
test "property: wide offsets reject overflow or invalid signs without wrapping" {
  @qc.check(
    (sample : (Int64, Int64)) => {
      let (offset, length) = sample
      let problem = failure(() => @arrow.ArrayData::new(Null, length, offset~))
      if offset < 0L || length < 0L {
        problem is Some(Invalid(_))
      } else if offset > 9223372036854775807L - length {
        problem is Some(LimitExceeded(_))
      } else {
        problem is None
      }
    },
    count=300U,
    seed=20261204UL,
  )
}
