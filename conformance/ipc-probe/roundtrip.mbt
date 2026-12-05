///|
fn roundtrip_response(input : Bytes, format : String) -> Json {
  let input_file = format == "file" ||
    format == "file-slice" ||
    format == "file-repeat" ||
    format == "file-lz4" ||
    format == "file-to-stream"
  let output_file = format == "file" ||
    format == "file-slice" ||
    format == "file-repeat" ||
    format == "stream-to-file"
  let decoded = Ok(
    if input_file {
      let reader = @ipc.FileReader::new(@arrow.Buffer::new(input).view())
      let count = reader.num_batches()
      let reversed = Array::makei(count, index => {
        reader.get_batch(count - 1 - index)
      })
      let batches = if format == "file-repeat" {
        ReadOnlyArray::makei(2 * count, index => {
          if index < count {
            reversed[index]
          } else {
            reader.get_batch(index - count)
          }
        })
      } else {
        ReadOnlyArray::makei(count, index => reversed[count - 1 - index])
      }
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
        let batches = if format == "file-slice" || format == "stream-slice" {
          ReadOnlyArray::makei(batches.length(), index => {
            let batch = batches[index]
            batch.slice(1L, batch.num_rows - 1L)
          })
        } else {
          batches
        }
        let bytes = if format == "file-lz4" || format == "stream-to-file-lz4" {
          @ipc.write_file_lz4(schema, batches, metadata~)
        } else if output_file {
          @ipc.write_file(schema, batches, metadata~)
        } else if format == "stream-deltas" {
          @ipc.write_stream_with_dictionary_deltas(schema, batches)
        } else {
          @ipc.write_stream(schema, batches)
        }
        { "kind": "ok", "hex": Json::string(@hex.encode(bytes[:])) }
      } catch {
        error => error_json(error, "roundtrip")
      }
  }
}
