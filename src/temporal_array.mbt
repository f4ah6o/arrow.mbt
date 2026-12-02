///|
/// The logical unit is carried by the TemporalArray's DataType. Integer
/// payloads preserve the stored units and never pass through a float.
#derive(Eq, Debug)
pub(all) enum TemporalValue {
  Ticks(Int64)
  DayTime(Int32, Int32)
  MonthDayNano(Int32, Int32, Int64)
}

///|
pub struct TemporalArray {
  data : ArrayData
}

///|
pub fn TemporalArray::new(data : ArrayData) -> TemporalArray raise ArrowError {
  match data.data_type {
    Date32
    | Date64
    | Time32(_)
    | Time64(_)
    | Timestamp(_, _)
    | Duration(_)
    | Interval(_) => { data, }
    _ => raise Invalid("expected a temporal array")
  }
}

///|
pub fn TemporalArray::slice(
  self : TemporalArray,
  offset : Int64,
  length : Int64,
) -> TemporalArray raise ArrowError {
  { data: self.data.slice(offset, length), }
}

///|
fn TimeUnit::day_ticks(self : TimeUnit) -> Int64 {
  match self {
    Second => 86400L
    Millisecond => 86400000L
    Microsecond => 86400000000L
    Nanosecond => 86400000000000L
  }
}

///|
fn validate_ticks(data_type : DataType, value : Int64) -> Unit raise ArrowError {
  match data_type {
    Date64 =>
      if value % 86400000L != 0L {
        raise Invalid("Date64 value must represent a whole day")
      }
    Time32(unit) | Time64(unit) =>
      if value < 0L || value >= unit.day_ticks() {
        raise Invalid("time value falls outside its day")
      }
    _ => ()
  }
}

///|
pub fn TemporalArray::get(
  self : TemporalArray,
  index : Int64,
) -> TemporalValue? raise ArrowError {
  guard self.data.typed_slot(index) is Some(slot) else { return None }
  let data = self.data
  let width = fixed_width(data.data_type)
  let byte_offset = (slot * width.to_int64()).to_int()
  let buffer = data.buffers[0]
  let value : TemporalValue = match data.data_type {
    Interval(DayTime) =>
      DayTime(
        buffer.read_le(byte_offset, 4).to_int(),
        buffer.read_le(byte_offset + 4, 4).to_int(),
      )
    Interval(MonthDayNano) =>
      MonthDayNano(
        buffer.read_le(byte_offset, 4).to_int(),
        buffer.read_le(byte_offset + 4, 4).to_int(),
        buffer.read_le(byte_offset + 8, 8),
      )
    _ => {
      let ticks = signed_bits(buffer.read_le(byte_offset, width), width)
      validate_ticks(data.data_type, ticks)
      Ticks(ticks)
    }
  }
  Some(value)
}

///|
pub fn TemporalArray::validate(self : TemporalArray) -> Unit raise ArrowError {
  for index in 0L..<self.data.length {
    ignore(self.get(index))
  }
}
