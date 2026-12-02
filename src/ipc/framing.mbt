///|
priv struct Frame {
  header : Table
  body : @arrow.BufferView
  kind : Int64
  version : Int64
  metadata_size : Int32
  next : Int32
}

///|
fn frame_at(
  data : @arrow.BufferView,
  offset : Int32,
  limits : ReadLimits,
) -> Frame? raise @arrow.ArrowError {
  if offset == data.length {
    return None
  }
  let first = signed(data, offset, 4)
  let prefix = if first == -1L { 8 } else { 4 }
  ignore(data.slice(offset, prefix))
  let start = offset + prefix
  let size = if prefix == 8 { signed(data, offset + 4, 4) } else { first }
  if size == 0L {
    if start != data.length {
      raise @arrow.Invalid("bytes following IPC EOS")
    }
    return None
  }
  let size = bounded(size, data.length - start)
  if size > limits.max_metadata_bytes {
    raise @arrow.LimitExceeded("IPC metadata size")
  }
  let message = Table::root(data.slice(start, size))
  let version = message.number(0, 2, 0L)
  check_version(version)
  let kind = message.number(1, 1, 0L)
  let header = message.required_table(2)
  let body_start = start + size
  let body_size = bounded(message.number(3, 8, 0L), data.length - body_start)
  if body_size > limits.max_body_bytes {
    raise @arrow.LimitExceeded("IPC body size")
  }
  if kind == 1L && body_size != 0 {
    raise @arrow.Invalid("IPC schema message has a body")
  }
  if message.vector(4, 4, limits.max_fields).count != 0 {
    raise @arrow.Unsupported("IPC message custom metadata")
  }
  Some({
    header,
    kind,
    version,
    metadata_size: prefix + size,
    body: data.slice(body_start, body_size),
    next: body_start + body_size,
  })
}
