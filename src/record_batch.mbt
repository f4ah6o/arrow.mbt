///|
/// Ordered columns paired with their schema.
pub struct RecordBatch {
  schema : Schema
  columns : ReadOnlyArray[ArrayData]
  num_rows : Int64
}

///|
/// Checks schema, row counts and physical nullability. Use validate_full
/// to check logical nullability through encoded columns and validate values.
pub fn RecordBatch::new(
  schema : Schema,
  columns : ReadOnlyArray[ArrayData],
  num_rows? : Int64,
) -> RecordBatch raise ArrowError {
  if schema.fields.length() != columns.length() {
    raise Invalid("record batch column count differs from its schema")
  }
  let rows = match num_rows {
    Some(rows) => rows
    None => if columns.is_empty() { 0L } else { columns[0].length }
  }
  if rows < 0L {
    raise Invalid("negative record batch row count")
  }
  for index in 0..<columns.length() {
    let column = columns[index]
    let field = schema.fields[index]
    if column.data_type != field.data_type || column.length != rows {
      raise Invalid("column type or row count differs at field " + field.name)
    }
    if !field.nullable {
      if column.data_type is Null && rows != 0L {
        raise Invalid("null in non-nullable field " + field.name)
      }
      if column.validity is Some(bitmap) {
        for slot in column.offset..<(column.offset + rows) {
          if bitmap.get(slot) != Some(true) {
            raise Invalid("null in non-nullable field " + field.name)
          }
        }
      }
    }
  }
  { schema, columns, num_rows: rows, }
}

///|
pub fn RecordBatch::column(self : RecordBatch, index : Int32) -> ArrayData? {
  self.columns.get(index)
}

///|
pub fn RecordBatch::slice(
  self : RecordBatch,
  offset : Int64,
  length : Int64,
) -> RecordBatch raise ArrowError {
  check_range(offset, length, self.num_rows)
  {
    schema: self.schema,
    columns: self.columns.map(column => column.slice(offset, length)),
    num_rows: length,
  }
}

///|
/// Validates the retained views and the logical nullability of top-level fields.
pub fn RecordBatch::validate_full(self : RecordBatch) -> Unit raise ArrowError {
  for index in 0..<self.columns.length() {
    let column = self.columns[index]
    let field = self.schema.fields[index]
    column.validate_full()
    if !field.nullable && column.has_encoded_nulls() {
      raise Invalid("logical null in non-nullable field " + field.name)
    }
  }
}
