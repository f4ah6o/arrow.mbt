///|
fn roundtrip_response(input : Bytes, format : String) -> Json {
  let decoded = Ok(
    if format == "file" {
      let reader = @ipc.FileReader::new(@arrow.Buffer::new(input).view())
      let batches = ReadOnlyArray::makei(reader.num_batches(), index => {
        reader.get_batch(index)
      })
      (reader.schema, batches, reader.metadata)
    } else {
      let stream = @ipc.read_stream(input)
      (stream.schema, stream.batches, [])
    },
  ) catch {
    error => Err(error)
  }
  match decoded {
    Err(error) => error_json(error, "decode")
    Ok((schema, batches, metadata)) =>
      try {
        let bytes = if format == "file" {
          @ipc.write_file(schema, batches, metadata~)
        } else {
          @ipc.write_stream(schema, batches)
        }
        { "kind": "ok", "hex": Json::string(@hex.encode(bytes[:])) }
      } catch {
        error => error_json(error, "roundtrip")
      }
  }
}
