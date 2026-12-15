///|
test "fuzz: IPC Stream reader never panics on mutated bytes" {
  let report = @fuzz.fuzz_with_feedback(
    @arrow-fuzz.fuzz_ipc_stream_target,
    seeds=@arrow-fuzz.ipc_stream_seeds(),
    config=@fuzz.FuzzConfig::new(
      seed=20261215UL,
      max_iterations=400,
      max_input_len=4096,
      max_mutations_per_step=4,
      shrink_budget=128,
    ),
  )
  assert_eq(report.finding, None)
  assert_true(report.unique_features >= 3)
}

///|
test "fuzz: IPC File reader never panics on mutated bytes" {
  let report = @fuzz.fuzz_with_feedback(
    @arrow-fuzz.fuzz_ipc_file_target,
    seeds=@arrow-fuzz.ipc_file_seeds(),
    config=@fuzz.FuzzConfig::new(
      seed=20261216UL,
      max_iterations=400,
      max_input_len=4096,
      max_mutations_per_step=4,
      shrink_budget=128,
    ),
  )
  assert_eq(report.finding, None)
  assert_true(report.unique_features >= 3)
}

///|
test "fuzz: structured scalar batches round-trip through Stream, File, and LZ4 File" {
  let report = @fuzz.fuzz_typed(
    @arrow-fuzz.scalar_rows_gen(),
    @arrow-fuzz.verify_scalar_roundtrip,
    config=@fuzz.FuzzConfig::new(
      seed=20261217UL,
      max_iterations=150,
      max_input_len=1024,
      max_mutations_per_step=3,
      shrink_budget=64,
    ),
  )
  assert_eq(report.finding, None)
}
