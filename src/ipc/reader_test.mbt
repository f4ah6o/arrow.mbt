///|
test "truncated prefixes and invalid file magic raise typed errors" {
  let empty_stream = try {
    ignore(@ipc.read_stream(b""))
    false
  } catch {
    Invalid(_) => true
    _ => false
  }
  assert_true(empty_stream)
  let incomplete = try {
    ignore(@ipc.read_stream(b"\xff\xff\xff\xff"))
    false
  } catch {
    Invalid(_) => true
    _ => false
  }
  assert_true(incomplete)
  let bad_magic = try {
    ignore(@ipc.read_file(b"not an Arrow file"))
    false
  } catch {
    Invalid(_) => true
    _ => false
  }
  assert_true(bad_magic)
}

///|
test "metadata and message limits are checked before decoding" {
  let metadata_limit = { ..@ipc.ReadLimits::default(), max_metadata_bytes: 2, }
  let message_limit = { ..@ipc.ReadLimits::default(), max_messages: 0, }
  for limits in [metadata_limit, message_limit] {
    let rejected = try {
      ignore(@ipc.read_stream(b"\x04\x00\x00\x00\x00\x00\x00\x00", limits~))
      false
    } catch {
      LimitExceeded(_) => true
      _ => false
    }
    assert_true(rejected)
  }
}
