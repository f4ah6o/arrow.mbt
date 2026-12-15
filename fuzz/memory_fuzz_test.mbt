///|
priv struct BitmapSliceCase {
  bytes : Bytes
  bit_offset : Int64
  length : Int64
  slice_offset : Int64
  slice_length : Int64
}

///|
fn bitmap_slice_gen() -> @gen.Gen[BitmapSliceCase] {
  @gen.Gen::new(fn(u : @gen.Unstructured) -> BitmapSliceCase {
    let bytes = u.next_bytes(max_len=16)
    let total_bits = bytes.length() * 8
    let bit_offset = if total_bits == 0 {
      0L
    } else {
      u.int_in_range(0, total_bits).to_int64()
    }
    let max_len = total_bits - bit_offset.to_int()
    let length = if max_len <= 0 {
      0L
    } else {
      u.int_in_range(0, max_len).to_int64()
    }
    let slice_offset = if length == 0L {
      0L
    } else {
      u.int_in_range(0, length.to_int()).to_int64()
    }
    let max_slice = length.to_int() - slice_offset.to_int()
    let slice_length = if max_slice <= 0 {
      0L
    } else {
      u.int_in_range(0, max_slice).to_int64()
    }
    { bytes, bit_offset, length, slice_offset, slice_length }
  })
}

///|
test "fuzz: Bitmap and ValidityBitmap slices match bit-level model" {
  let report = @fuzz.fuzz_typed(
    bitmap_slice_gen(),
    fn(c : BitmapSliceCase) -> @fuzz.FuzzVerdict {
      let view = @arrow.Buffer::new(c.bytes).view()
      let bitmap = @arrow.Bitmap::new(view, c.length, bit_offset=c.bit_offset) catch {
        err =>
          return Fail(
            "Bitmap::new failed on valid bounds: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      let sliced = bitmap.slice(c.slice_offset, c.slice_length) catch {
        err =>
          return Fail(
            "Bitmap::slice failed on valid bounds: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      let validity = @arrow.ValidityBitmap::from_bitmap(bitmap).slice(
        c.slice_offset,
        c.slice_length,
      ) catch {
        err =>
          return Fail(
            "ValidityBitmap::slice failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      for i = 0L; i < c.slice_length; i = i + 1L {
        let abs_bit = c.bit_offset + c.slice_offset + i
        let byte = c.bytes[(abs_bit / 8L).to_int()].to_int()
        let expected = Some((byte & (1 << (abs_bit % 8L).to_int())) != 0)
        if sliced.get(i) != expected {
          return Fail("Bitmap::get mismatch at index \{i}")
        }
        if validity.is_valid(i) != expected {
          return Fail("ValidityBitmap::is_valid mismatch at index \{i}")
        }
      }
      if sliced.get(-1L) != None || sliced.get(c.slice_length) != None {
        return Fail("Bitmap::get out-of-bounds did not return None")
      }
      if validity.is_valid(-1L) != None ||
        validity.is_valid(c.slice_length) != None {
        return Fail("ValidityBitmap::is_valid out-of-bounds did not return None")
      }
      Pass
    },
    config=@fuzz.FuzzConfig::new(
      seed=20261218UL,
      max_iterations=300,
      max_input_len=64,
    ),
  )
  assert_eq(report.finding, None)
}

///|
test "fuzz: RecordBatch::slice preserves row values and passes validate_full" {
  let case_gen = @gen.pair(
    @arrow-fuzz.scalar_rows_gen(),
    @gen.pair(@gen.int_range(0, 24), @gen.int_range(0, 24)),
  )
  let report = @fuzz.fuzz_typed(
    case_gen,
    fn(pair) -> @fuzz.FuzzVerdict {
      let (rows, (raw_off, raw_len)) = pair
      let schema = @arrow.Schema::new([
        @arrow.Field::new("id", Integer(Int64)),
        @arrow.Field::new("label", Utf8),
      ]) catch {
        err =>
          return Fail("schema failed: \{@arrow-fuzz.format_arrow_error(err)}")
      }
      let id_builder = @arrow.ArrayBuilder::new(Integer(Int64)) catch {
        err =>
          return Fail(
            "id builder failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      let label_builder = @arrow.ArrayBuilder::new(Utf8) catch {
        err =>
          return Fail(
            "label builder failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      for row in rows {
        id_builder.append(row.id.map(fn(v) { @arrow.Scalar::Signed(v) })) catch {
          err =>
            return Fail(
              "id append failed: \{@arrow-fuzz.format_arrow_error(err)}",
            )
        }
        label_builder.append(row.label.map(fn(v) { @arrow.Scalar::Text(v) })) catch {
          err =>
            return Fail(
              "label append failed: \{@arrow-fuzz.format_arrow_error(err)}",
            )
        }
      }
      let batch = @arrow.RecordBatch::new(schema, [
        id_builder.finish() catch {
          err =>
            return Fail(
              "id finish failed: \{@arrow-fuzz.format_arrow_error(err)}",
            )
        },
        label_builder.finish() catch {
          err =>
            return Fail(
              "label finish failed: \{@arrow-fuzz.format_arrow_error(err)}",
            )
        },
      ]) catch {
        err =>
          return Fail("batch failed: \{@arrow-fuzz.format_arrow_error(err)}")
      }
      let n = rows.length()
      let off = if n == 0 { 0 } else { raw_off % (n + 1) }
      let max_len = n - off
      let len = if max_len == 0 { 0 } else { raw_len % (max_len + 1) }
      let sliced = batch.slice(off.to_int64(), len.to_int64()) catch {
        err =>
          return Fail(
            "RecordBatch::slice failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      sliced.validate_full() catch {
        err =>
          return Fail(
            "sliced validate_full failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      let ids = @arrow.PrimitiveArray::signed(sliced.columns[0]) catch {
        err =>
          return Fail(
            "signed view failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      let labels = @arrow.StringArray::new(sliced.columns[1]) catch {
        err =>
          return Fail(
            "string view failed: \{@arrow-fuzz.format_arrow_error(err)}",
          )
      }
      for i = 0; i < len; i = i + 1 {
        let got_id = ids.get(i.to_int64()) catch {
          err =>
            return Fail(
              "ids.get failed: \{@arrow-fuzz.format_arrow_error(err)}",
            )
        }
        if got_id != rows[off + i].id {
          return Fail("sliced id mismatch at \{i}")
        }
        let got_label = labels.get(i.to_int64()) catch {
          err =>
            return Fail(
              "labels.get failed: \{@arrow-fuzz.format_arrow_error(err)}",
            )
        }
        if got_label != rows[off + i].label {
          return Fail("sliced label mismatch at \{i}")
        }
      }
      Pass
    },
    config=@fuzz.FuzzConfig::new(
      seed=20261219UL,
      max_iterations=200,
      max_input_len=512,
    ),
  )
  assert_eq(report.finding, None)
}
