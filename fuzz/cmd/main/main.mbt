///|
fn report_campaign(name : String, report : @fuzz.FuzzReport) -> Bool {
  println("[\{name}]")
  println(
    "  iterations=\{report.iterations} passes=\{report.passes} rejects=\{report.rejects} corpus=\{report.corpus_size} features=\{report.unique_features}",
  )
  match report.finding {
    Some(f) => {
      println("  FAIL: \{f.reason}")
      println(
        "  minimized_hex=\{@fuzz.bytes_to_hex(f.minimized_input)} sha256=\{f.minimized_sha256} shrink_steps=\{f.shrink_steps}",
      )
      false
    }
    None => {
      println("  OK: no findings")
      true
    }
  }
}

///|
fn main {
  let mut all_ok = true

  let stream_report = @fuzz.fuzz_with_feedback(
    @arrow_fuzz.fuzz_ipc_stream_target,
    seeds=@arrow_fuzz.ipc_stream_seeds(),
    config=@fuzz.FuzzConfig::new(
      seed=20261215UL,
      max_iterations=2000,
      max_input_len=4096,
      max_mutations_per_step=4,
      shrink_budget=256,
    ),
  )
  if !report_campaign("ipc_stream", stream_report) {
    all_ok = false
  }

  let file_report = @fuzz.fuzz_with_feedback(
    @arrow_fuzz.fuzz_ipc_file_target,
    seeds=@arrow-fuzz.ipc_file_seeds(),
    config=@fuzz.FuzzConfig::new(
      seed=20261216UL,
      max_iterations=2000,
      max_input_len=4096,
      max_mutations_per_step=4,
      shrink_budget=256,
    ),
  )
  if !report_campaign("ipc_file", file_report) {
    all_ok = false
  }

  let roundtrip_report = @fuzz.fuzz_typed(
    @arrow_fuzz.scalar_rows_gen(),
    @arrow_fuzz.verify_scalar_roundtrip,
    config=@fuzz.FuzzConfig::new(
      seed=20261217UL,
      max_iterations=500,
      max_input_len=1024,
      max_mutations_per_step=3,
      shrink_budget=128,
    ),
  )
  if !report_campaign("ipc_roundtrip", roundtrip_report) {
    all_ok = false
  }

  let nested_report = @fuzz.fuzz_typed(
    @arrow_fuzz.nested_case_gen(),
    @arrow-fuzz.verify_nested_roundtrip,
    config=@fuzz.FuzzConfig::new(
      seed=20261218UL,
      max_iterations=500,
      max_input_len=1024,
      max_mutations_per_step=3,
      shrink_budget=128,
    ),
  )
  if !report_campaign("ipc_nested_roundtrip", nested_report) {
    all_ok = false
  }

  let dict_report = @fuzz.fuzz_typed(
    @arrow_fuzz.dictionary_case_gen(),
    @arrow-fuzz.verify_dictionary_roundtrip,
    config=@fuzz.FuzzConfig::new(
      seed=20261219UL,
      max_iterations=500,
      max_input_len=1024,
      max_mutations_per_step=3,
      shrink_budget=128,
    ),
  )
  if !report_campaign("ipc_dictionary_roundtrip", dict_report) {
    all_ok = false
  }

  let view_report = @fuzz.fuzz_typed(
    @arrow_fuzz.view_case_gen(),
    @arrow-fuzz.verify_view_roundtrip,
    config=@fuzz.FuzzConfig::new(
      seed=20261220UL,
      max_iterations=500,
      max_input_len=1024,
      max_mutations_per_step=3,
      shrink_budget=128,
    ),
  )
  if !report_campaign("ipc_view_roundtrip", view_report) {
    all_ok = false
  }

  let map_report = @fuzz.fuzz_typed(
    @arrow_fuzz.map_case_gen(),
    @arrow-fuzz.verify_map_roundtrip,
    config=@fuzz.FuzzConfig::new(
      seed=20261221UL,
      max_iterations=500,
      max_input_len=1024,
      max_mutations_per_step=3,
      shrink_budget=128,
    ),
  )
  if !report_campaign("ipc_map_roundtrip", map_report) {
    all_ok = false
  }

  if !all_ok {
    abort("moon-fuzz campaign found a failure")
  }
}
