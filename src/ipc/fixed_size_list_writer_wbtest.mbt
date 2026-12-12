///|
test "FixedSizeList writer budgets selected rows, values and all three aligned buffers" {
  for
    element in [
      @arrow.DataType::Integer(Int8),
      Integer(UInt8),
      Integer(Int16),
      Integer(UInt16),
      Integer(Int32),
      Integer(UInt32),
      Integer(Int64),
      Integer(UInt64),
      FloatingPoint(Half),
      FloatingPoint(Single),
      FloatingPoint(Double),
    ] {
    check_fixed_size_list_budget(element)
  }
}

///|
fn check_fixed_size_list_budget(element : @arrow.DataType) -> Unit raise {
  let leaf = @arrow.Field::new("", element)
  let (body_limit, values, selected_values) = match element {
    Integer(Int8) => (24, b"\x01\x02\x80\xad\x7f", b"\x80\xad\x7f")
    Integer(UInt8) => (24, b"\x01\x02\x00\x80\xff", b"\x00\x80\xff")
    Integer(Int16) =>
      (
        24, b"\x01\x00\x02\x00\x00\x80\xad\xde\xff\x7f", b"\x00\x80\xad\xde\xff\x7f",
      )
    Integer(UInt16) =>
      (
        24, b"\x01\x00\x02\x00\x00\x00\x00\x80\xff\xff", b"\x00\x00\x00\x80\xff\xff",
      )
    Integer(Int32) =>
      (
        32, b"\x01\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x80\xef\xbe\xad\xde\xff\xff\xff\x7f",
        b"\x00\x00\x00\x80\xef\xbe\xad\xde\xff\xff\xff\x7f",
      )
    Integer(UInt32) =>
      (
        32, b"\x01\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\xef\xbe\xad\xde\xff\xff\xff\xff",
        b"\x00\x00\x00\x00\xef\xbe\xad\xde\xff\xff\xff\xff",
      )
    Integer(Int64) =>
      (
        40, b"\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x80\xef\xbe\xad\xde\xef\xbe\xad\xde\xff\xff\xff\xff\xff\xff\xff\x7f",
        b"\x00\x00\x00\x00\x00\x00\x00\x80\xef\xbe\xad\xde\xef\xbe\xad\xde\xff\xff\xff\xff\xff\xff\xff\x7f",
      )
    Integer(UInt64) =>
      (
        40, b"\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x67\x45\x23\x01\xef\xbe\xad\xde\xff\xff\xff\xff\xff\xff\xff\xff",
        b"\x00\x00\x00\x00\x00\x00\x00\x00\x67\x45\x23\x01\xef\xbe\xad\xde\xff\xff\xff\xff\xff\xff\xff\xff",
      )
    FloatingPoint(Half) =>
      (
        24,
        b"\x00\x3c\x00\x3c\x00\x80\x45\x7e\x00\x3c",
        b"\x00\x80\x45\x7e\x00\x3c",
      )
    FloatingPoint(Single) =>
      (
        32,
        b"\x00\x00\x80\x3f\x00\x00\x80\x3f\x00\x00\x00\x80\x45\x23\xc1\x7f\x00\x00\x80\x3f",
        b"\x00\x00\x00\x80\x45\x23\xc1\x7f\x00\x00\x80\x3f",
      )
    FloatingPoint(Double) =>
      (
        40,
        b"\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x80\x45\x23\x01\x00\x00\x00\xf8\x7f\x00\x00\x00\x00\x00\x00\xf0\x3f",
        b"\x00\x00\x00\x00\x00\x00\x00\x80\x45\x23\x01\x00\x00\x00\xf8\x7f\x00\x00\x00\x00\x00\x00\xf0\x3f",
      )
    _ => abort("invalid FixedSizeList test element")
  }
  let kind : @arrow.DataType = FixedSizeList(leaf, 1)
  let schema = @arrow.Schema::new([@arrow.Field::new("vector", kind)])
  let child = @arrow.ArrayData::new(
    leaf.data_type,
    4L,
    offset=1L,
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x17").view(), 5L),
    buffers=[@arrow.Buffer::new(values).view()],
  )
  let parent = @arrow.ArrayData::new(
    kind,
    4L,
    children=[child],
    validity=@arrow.Bitmap::new(@arrow.Buffer::new(b"\x0b").view(), 4L),
  )
  let batch = @arrow.RecordBatch::new(schema, [parent]).slice(1L, 3L)
  let limits = {
    ..ReadLimits::default(),
    max_rows: 3L,
    max_values_per_batch: 6L,
    max_fields: 2,
    max_depth: 2,
    max_body_bytes: body_limit,
  }
  // Two FieldNodes and three Buffer entries: parent validity, child validity,
  // and 3, 6, 12 or 24 child value bytes, including bytes under the null parent.
  assert_eq(
    preflight_batch_size(
      batch.columns,
      176,
      body_limit,
      IPC_RECORD_METADATA_BASE,
    ),
    (184 + body_limit).to_int64(),
  )
  assert_true(
    (Ok(
      preflight_batch_size(
        batch.columns,
        175,
        body_limit,
        IPC_RECORD_METADATA_BASE,
      ),
    ) catch {
      error => Err(error)
    })
    is Err(@arrow.LimitExceeded(_)),
  )
  for file in [true, false] {
    fn write(
      limits : ReadLimits,
      output_limit : Int32,
    ) -> Bytes raise @arrow.ArrowError {
      if file {
        write_file_with_limits(schema, [batch], [], limits, output_limit~)
      } else {
        write_stream_with_limits(
          schema,
          [batch],
          limits,
          emit_deltas=false,
          output_limit~,
        )
      }
    }
    let bytes = write(limits, IPC_WRITE_MAX_BYTES)
    assert_eq(write(limits, bytes.length()), bytes)
    assert_true(
      (Ok(write(limits, bytes.length() - 1)) catch { error => Err(error) })
      is Err(@arrow.LimitExceeded(_)),
    )
    for
      tighter in [
        { ..limits, max_body_bytes: body_limit - 1, },
        { ..limits, max_values_per_batch: 5L, },
        { ..limits, max_rows: 2L, },
        { ..limits, max_fields: 1, },
        { ..limits, max_depth: 1, },
      ] {
      assert_true(
        (Ok(write(tighter, IPC_WRITE_MAX_BYTES)) catch { error => Err(error) })
        is Err(@arrow.LimitExceeded(_)),
      )
    }
    let selected = if file {
      read_file(bytes).batches[0]
    } else {
      read_stream(bytes).batches[0]
    }
    assert_eq(selected.schema, schema)
    let column = selected.columns[0]
    assert_eq(column.buffers.length(), 0)
    assert_false(column.is_physically_null(0L))
    assert_true(column.is_physically_null(1L))
    assert_false(column.is_physically_null(2L))
    assert_false(column.children[0].is_physically_null(0L))
    assert_true(column.children[0].is_physically_null(1L))
    assert_false(column.children[0].is_physically_null(2L))
    assert_eq(
      column.children[0].buffers[0].as_bytes_view(),
      selected_values[:],
    )
  }
}

///|
test "FixedSizeList width zero does not multiply or divide by its parent offset" {
  for
    element in [
      @arrow.DataType::Integer(Int8),
      Integer(UInt8),
      Integer(Int16),
      Integer(UInt16),
      Integer(Int32),
      Integer(UInt32),
      Integer(Int64),
      Integer(UInt64),
      FloatingPoint(Half),
      FloatingPoint(Single),
    ] {
    let leaf = @arrow.Field::new("", element)
    let kind : @arrow.DataType = FixedSizeList(leaf, 0)
    let schema = @arrow.Schema::new([@arrow.Field::new("zero", kind)])
    let child = @arrow.ArrayData::new(leaf.data_type, 0L, buffers=[
      @arrow.Buffer::new(b"").view(),
    ])
    let parent = @arrow.ArrayData::new(kind, 1L, offset=9223372036854775806L, children=[
      child,
    ])
    let batch = @arrow.RecordBatch::new(schema, [parent])
    for
      batches in [
        read_stream(write_stream(schema, [batch])).batches,
        read_file(write_file(schema, [batch])).batches,
        read_file(write_file_lz4(schema, [batch])).batches,
      ] {
      assert_eq(batches[0].columns[0].children[0].length, 0L)
      assert_eq(batches[0].num_rows, 1L)
    }
  }
}

///|
test "FixedSizeList rejects unsupported placement, leaves and writer modes with no batches" {
  let float = @arrow.Field::new("", FloatingPoint(Single))
  let fixed = @arrow.Field::new("vector", FixedSizeList(float, 2))
  let double = @arrow.Field::new(
    "wide",
    FixedSizeList(@arrow.Field::new("", FloatingPoint(Double)), 2),
  )
  let half = @arrow.Field::new(
    "half",
    FixedSizeList(@arrow.Field::new("", FloatingPoint(Half)), 2),
  )
  let signed = @arrow.Field::new(
    "signed",
    FixedSizeList(@arrow.Field::new("", Integer(Int8)), 2),
  )
  let unsigned = @arrow.Field::new(
    "unsigned",
    FixedSizeList(@arrow.Field::new("", Integer(UInt8)), 2),
  )
  let signed16 = @arrow.Field::new(
    "signed16",
    FixedSizeList(@arrow.Field::new("", Integer(Int16)), 2),
  )
  let unsigned16 = @arrow.Field::new(
    "unsigned16",
    FixedSizeList(@arrow.Field::new("", Integer(UInt16)), 2),
  )
  let supported = [fixed, double, half, signed, unsigned, signed16, unsigned16]
  let unsupported : Array[@arrow.DataType] = [
    List(fixed),
    Struct([fixed]),
    List(double),
    Struct([double]),
    List(half),
    Struct([half]),
    List(signed),
    Struct([signed]),
    List(unsigned),
    Struct([unsigned]),
    List(signed16),
    Struct([signed16]),
    LargeList(signed16),
    List(unsigned16),
    Struct([unsigned16]),
    LargeList(unsigned16),
    LargeList(signed),
    List(@arrow.Field::new("struct", Struct([signed]))),
    Struct([@arrow.Field::new("list", List(signed))]),
    List(@arrow.Field::new("struct", Struct([fixed]))),
    Struct([@arrow.Field::new("list", List(fixed))]),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Utf8, nullable=false), fixed]),
        nullable=false,
      ),
      false,
    ),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Utf8, nullable=false), signed]),
        nullable=false,
      ),
      false,
    ),
    Map(
      @arrow.Field::new(
        "entries",
        Struct([@arrow.Field::new("key", Utf8, nullable=false), signed16]),
        nullable=false,
      ),
      false,
    ),
    FixedSizeList(fixed, 1),
    FixedSizeList(half, 1),
    FixedSizeList(signed, 1),
    FixedSizeList(unsigned, 1),
    FixedSizeList(signed16, 1),
    FixedSizeList(unsigned16, 0),
    FixedSizeList(unsigned16, 1),
    FixedSizeList(@arrow.Field::new("", Boolean), 1),
    FixedSizeList(@arrow.Field::new("", Utf8), 1),
    FixedSizeList(@arrow.Field::new("", Dictionary(Int8, Utf8, false)), 1),
  ]
  for
    element in [
      @arrow.DataType::Integer(Int32),
      Integer(UInt32),
      Integer(Int64),
      Integer(UInt64),
    ] {
    let field = @arrow.Field::new(
      "vector",
      FixedSizeList(@arrow.Field::new("", element), 2),
    )
    supported.push(field)
    unsupported.push(List(field))
    unsupported.push(Struct([field]))
    unsupported.push(FixedSizeList(field, 1))
  }
  for field in supported {
    let schema = @arrow.Schema::new([field])
    assert_eq(read_file(write_file(schema, [])).schema, schema)
    assert_eq(read_stream(write_stream(schema, [])).schema, schema)
    let compressed = read_file(write_file_lz4(schema, []))
    assert_eq(compressed.schema, schema)
    assert_eq(compressed.batches.length(), 0)
    assert_true(
      (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
        error => Err(error)
      })
      is Err(@arrow.Unsupported(_)),
    )
  }
  for kind in unsupported {
    let schema = @arrow.Schema::new([@arrow.Field::new("unsupported", kind)])
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_file_lz4(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
        error => Err(error)
      })
      is Err(@arrow.Unsupported(_)),
    )
  }
}

///|
test "a top-level FixedSizeList does not admit nested FixedSizeList fields" {
  let float = @arrow.Field::new("item", FloatingPoint(Single))
  let fixed = @arrow.Field::new("vector", FixedSizeList(float, 2))
  let nested = @arrow.Field::new(
    "nested_vector",
    FixedSizeList(float, 1),
  )
  let signed = @arrow.Field::new(
    "nested_signed",
    FixedSizeList(@arrow.Field::new("item", Integer(Int8)), 1),
  )
  let signed16 = @arrow.Field::new(
    "nested_signed16",
    FixedSizeList(@arrow.Field::new("item", Integer(Int16)), 1),
  )
  let unsigned16 = @arrow.Field::new(
    "nested_unsigned16",
    FixedSizeList(@arrow.Field::new("item", Integer(UInt16)), 1),
  )
  let kinds : Array[@arrow.DataType] = [
    Struct([nested]),
    List(nested),
    Struct([signed]),
    List(signed),
    Struct([signed16]),
    List(signed16),
    Struct([unsigned16]),
    List(unsigned16),
  ]
  for kind in kinds {
    let schema = @arrow.Schema::new([fixed, @arrow.Field::new("nested", kind)])
    assert_true(
      (Ok(write_stream(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_file(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_stream_with_dictionary_deltas(schema, [])) catch {
        error => Err(error)
      })
      is Err(@arrow.Unsupported(_)),
    )
    assert_true(
      (Ok(write_file_lz4(schema, [])) catch { error => Err(error) })
      is Err(@arrow.Unsupported(_)),
    )
  }
}

///|
test "FixedSizeList schema scratch distinguishes output and metadata limits" {
  let float = @arrow.Field::new("要素🙂", FloatingPoint(Single))
  let fixed = @arrow.Field::new("vector", FixedSizeList(float, 2))
  let fields : ReadOnlyArray[@arrow.Field] = [
    @arrow.Field::new("id", Integer(Int64)),
    fixed,
  ]
  let schema = @arrow.Schema::new(fields, metadata=[
    { key: b"schema", value: Some(Bytes::makei(513, _ => b'S')), },
  ])
  let limits = ReadLimits::default()
  for file in [true, false] {
    fn write(
      limits : ReadLimits,
      output_limit : Int32,
    ) -> Bytes raise @arrow.ArrowError {
      if file {
        write_file_with_limits(schema, [], [], limits, output_limit~)
      } else {
        write_stream_with_limits(
          schema,
          [],
          limits,
          emit_deltas=false,
          output_limit~,
        )
      }
    }
    let baseline = write(limits, IPC_WRITE_MAX_BYTES)
    assert_eq(write(limits, baseline.length()), baseline)
    assert_true(
      (Ok(write(limits, baseline.length() - 1)) catch { error => Err(error) })
      is Err(@arrow.LimitExceeded(_)),
    )
    let small = if file {
      write_file(@arrow.Schema::new(fields), []).length()
    } else {
      write_stream(@arrow.Schema::new(fields), []).length()
    }
    for cap in [32, small] {
      assert_true(
        (Ok(write(limits, cap)) catch { error => Err(error) })
        is Err(@arrow.LimitExceeded("IPC writer schema output byte limit")),
      )
    }
    for cap in [-2147483648, -1, 0, 7] {
      assert_true(
        (Ok(write(limits, cap)) catch { error => Err(error) })
        is Err(@arrow.LimitExceeded(_)),
      )
    }
    assert_true(
      (Ok(write({ ..limits, max_metadata_bytes: small, }, IPC_WRITE_MAX_BYTES)) catch {
        error => Err(error)
      })
      is Err(@arrow.LimitExceeded("IPC writer metadata byte limit")),
    )
  }
}

///|
test "FixedSizeList File footer scratch budgets footer-only metadata and the trailer" {
  let float = @arrow.Field::new("item", FloatingPoint(Single))
  let schema = @arrow.Schema::new([
    @arrow.Field::new("vector", FixedSizeList(float, 2)),
  ])
  let metadata : ReadOnlyArray[@arrow.KeyValue] = [
    { key: b"footer", value: Some(Bytes::makei(513, _ => b'F')), },
  ]
  let limits = ReadLimits::default()
  let small = write_file(schema, []).length()
  let baseline = write_file(schema, [], metadata~)
  assert_eq(
    write_file_with_limits(
      schema,
      [],
      metadata,
      limits,
      output_limit=baseline.length(),
    ),
    baseline,
  )
  for cap in [small, baseline.length() - 1] {
    assert_true(
      (Ok(
        write_file_with_limits(schema, [], metadata, limits, output_limit=cap),
      ) catch {
        error => Err(error)
      })
      is Err(@arrow.LimitExceeded("IPC writer footer output byte limit")),
    )
  }
  assert_true(
    (Ok(
      write_file_with_limits(schema, [], metadata, {
        ..limits,
        max_metadata_bytes: small,
      }),
    ) catch {
      error => Err(error)
    })
    is Err(@arrow.LimitExceeded("IPC writer metadata byte limit")),
  )
}

///|
test "bounded metadata accounts for the raw value terminator before copying" {
  let output = WireBytes::new(23)
  let scratch = output.bounded_metadata(100, 0, "test output limit")
  // The aligned budget is 16. Length plus payload fits, but the terminator does not.
  assert_true(
    (Ok(scratch.string(b"123456789012")) catch { error => Err(error) })
    is Err(@arrow.LimitExceeded("test output limit")),
  )
  assert_eq(scratch.bytes.length(), 0)
  assert_eq(scratch.string(b"12345678901"), 0)
  assert_eq(scratch.bytes.length(), 16)
}
