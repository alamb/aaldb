# Upstream workarounds

Code comments use the IDs below. Remove an entry and its comment when the
pinned dependency provides the missing behavior.

| ID | Behavior in aaldb | Requested upstream change | Repository and crate | Ticket |
|----|-------------------|---------------------------|----------------------|--------|
| W1 | The prompt owns the line-editor loop so each query span covers planning, execution and printing. | Add a hook to wrap statement execution in `exec_from_repl`. | apache/datafusion, `datafusion-cli` 56.0.0 | [datafusion#27950](https://github.com/apache/datafusion/issues/27950) |
| W2 | Several SQL statements submitted together share one root span. | Invoke the hook once per parsed statement, including in batch execution. The CLI currently splits or executes statements internally. | apache/datafusion, `datafusion-cli` 56.0.0 | [datafusion#27950](https://github.com/apache/datafusion/issues/27950) |
| W3 | The Parquet writer builds unshredded Variant objects and arrays. | Let `VariantArrayBuilder` accept a shredding schema so selected metrics can use typed Parquet columns. | apache/arrow-rs, `parquet-variant-compute` 60.2.0 | [arrow-rs#7895](https://github.com/apache/arrow-rs/issues/7895) |
| W4 | Use `to_json(attributes)` to print a Variant object at the prompt. The CLI formatter otherwise shows its storage struct. | Honor extension-type formatters when printing query results. | apache/datafusion, `datafusion-cli` 56.0.0 | None yet |
| W6 | Extract operator row counts as strings and cast them to integers in SQL. | Have `MetricsRecorder` record count metrics as numeric tracing fields so they reach OpenTelemetry with their original numeric type. | datafusion-contrib/datafusion-tracing, `datafusion-tracing` 56.0.0 | None yet |
| W7 | Replay uses `Variant::try_new` to validate each unshredded value read from disk. | Make `VariantArray::try_value` return an Arrow error for invalid serialized metadata and values. Its unshredded path calls `Variant::new`, which can panic. | apache/arrow-rs, `parquet-variant-compute` 60.2.0 | None yet |
| W8 | aaldb registers each CLI table function by name and passes its session cache manager to the cache functions. | Expose a library helper that registers the CLI functions on a `SessionContext` so embedders can pick up new functions when upgrading. | apache/datafusion, `datafusion-cli` 56.0.0 | None yet |
| W9 | [TextBench](benchmarks/textbench.md) sets `datafusion.runtime.metadata_cache_limit` to `8G` to cache Parquet metadata across scans. The 50 MiB default cannot hold even one file’s metadata (about 85 MB), and the dataset has 100 files. | Size the default metadata cache according to the available memory budget while retaining the explicit limit for tuning. | apache/datafusion, `datafusion-execution` 56.0.0 | None yet |
