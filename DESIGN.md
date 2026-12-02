# aaldb design

What aaldb is and the features it provides are described in the
[README](README.md). This document describes how those features are built.

## Command line

```shell
aaldb                              # interactive prompt, no tracing
aaldb --trace                      # interactive prompt, traces saved to ./traces
aaldb -c "select 1" -c "select 2"  # run statements and exit
aaldb -f query.sql                 # run a file and exit
echo "select 1;" | aaldb           # piped input

aaldb replay traces/*.parquet      # send saved traces to a collector
```

Options:

| Option | Default | Meaning |
|--------|---------|---------|
| `--trace` | off | Record traces and save them as Parquet files |
| `--trace-dir <dir>` | `./traces` | Where `--trace` writes its files (relative to the current directory) |
| `--otlp` | off | Send spans live to a collector over OTLP (with or without `--trace`) |

Tracing is opt-in: with neither `--trace` nor `--otlp`, no spans are
recorded and nothing is written.

The collector endpoint for `--otlp` and `replay` is the standard
`OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://localhost:4317`).

## Dependencies

All pinned to the DataFusion 56 / arrow 60 row of the cookbook's version
matrix.

| Crate | Version | Used for |
|-------|---------|----------|
| `datafusion` | 56.0.0 | Query engine |
| `datafusion-cli` | 56.0.0 | Statement execution, result printing, `\` commands, line editing helper, remote object stores |
| `datafusion-tracing` | 56.0.0 | Spans for planning phases and operators |
| `instrumented-object-store` | 56.0.0 | Spans for object store requests |
| `datafusion-variant` | 56.0.0 | Querying the Variant columns of trace files from SQL |
| `parquet` | 60.2.0, `variant_experimental` | Writing trace files |
| `parquet-variant`, `parquet-variant-compute` | 60.2.0 | Building Variant columns |
| `tracing`, `tracing-subscriber` | 0.1, 0.3 | Span API |
| `opentelemetry`, `opentelemetry_sdk`, `opentelemetry-otlp` | 0.31 | Span IDs, batch processor, OTLP export |
| `tracing-opentelemetry` | 0.32 | Bridge from `tracing` to OpenTelemetry |
| `rustyline` | 19 (same as `datafusion-cli`) | Prompt |
| `clap` | per the `cli` recipe | Argument parsing |
| `tokio` | 1 | Runtime |

## Architecture

```text
            ┌──────────────── main thread (tokio) ────────────────┐
 stdin ───▶ │ REPL loop ──▶ root span "query" per input           │
            │                └▶ datafusion-cli exec_from_commands │
            │                     └▶ traced SessionContext        │
            └───────────────────────────┬─────────────────────────┘
                                        │ spans (tracing → OpenTelemetry)
                                        ▼
            ┌──────── batch span processor thread (SDK) ──────────┐
            │ ParquetSpanExporter::export(Vec<SpanData>)          │
            │   └▶ RecordBatch with Variant columns ─▶ ArrowWriter│──▶ <trace-dir>/*.parquet
            └─────────────────────────────────────────────────────┘

 aaldb replay:  *.parquet ─▶ Vec<SpanData> ─▶ OTLP exporter ─▶ Jaeger
```

Proposed modules:

| File | Contents |
|------|----------|
| `src/main.rs` | Argument parsing, tracing setup and shutdown, dispatch |
| `src/context.rs` | Builds the traced `SessionContext` |
| `src/repl.rs` | The prompt loop |
| `src/trace/exporter.rs` | `ParquetSpanExporter` |
| `src/trace/schema.rs` | Trace file schema; `SpanData` ⇄ `RecordBatch` |
| `src/trace/replay.rs` | The `replay` subcommand |

### Session context

When `--trace` or `--otlp` is given, `context.rs` follows the `tracing`
recipe's `traced_context()` (without them, the instrumentation rules and
the object store wrapper are left out):

- `instrument_with_info_spans!` as the last physical optimizer rule, with
  `record_metrics(true)`: one span per operator.
- `instrument_rules_with_info_spans!` with `phase_only()`: one span per
  planning phase.
- `TracedObjectStoreRegistry`: one span per object store request.

and always adds what the `repl` and `variant` recipes need:

- `with_information_schema(true)` for `\d` and `SHOW TABLES`.
- `enable_url_table()` for `FROM 'file.parquet'`.
- `datafusion_cli`'s `DynamicObjectStoreCatalog`, so `FROM 's3://...'`
  works without registering a store first.
- `datafusion_variant::register_all`, so trace files can be queried with
  `attributes:['key']`.

### REPL loop

Each input must run inside one root span, so that all the spans of a
statement form one trace. `datafusion_cli::exec::exec_from_repl` offers no
way to do that (see [Upstream workarounds](#upstream-workarounds), W1), so
`repl.rs` has its own loop, modeled on `exec_from_repl`:

- `rustyline::Editor` with the public `datafusion_cli::helper::CliHelper`
  (multi-line statements, highlighting, hints).
- Lines starting with `\` go to `datafusion_cli::command::Command`.
- Anything else runs as

  ```rust
  exec::exec_from_commands(&ctx, vec![line], &print_options)
      .instrument(tracing::info_span!("query", sql = %line))
      .await
  ```

- Errors are printed and the loop continues. Ctrl-C cancels the running
  statement.

`-c` and `-f` use the same per-input wrapper without the prompt.

### Capturing spans

When `--trace` or `--otlp` is given, `main.rs` sets up `tracing` as in the
`tracing` recipe, with a different exporter:

- `tracing_opentelemetry::layer()` turns `tracing` spans into OpenTelemetry
  spans and assigns the trace and span IDs.
- With `--trace`: `SdkTracerProvider` with
  `with_batch_exporter(ParquetSpanExporter)`. The
  SDK's batch processor owns a dedicated thread that calls
  `export(Vec<SpanData>)`. Closing a span on the query path only enqueues
  it. **All Parquet encoding and file IO happen on that background
  thread.**
- With `--otlp`: a batch processor with the OTLP exporter (in addition to
  the Parquet one if both flags are given).
- `tracer_provider.shutdown()` on exit, which drains the queue and closes
  the open file.

Batch processor settings to change from the defaults:

- `max_queue_size`: the default of 2,048 spans is dropped-on-overflow and a
  single large query can exceed it. Raise it (starting point: 65,536).
- `scheduled_delay`: default 5 s. Keep, but call `force_flush()` before a
  statement that reads the trace directory (or expose a `\flush`-style
  command) so a user can query the trace of the statement they just ran.

### Trace file format

One row per span. Fixed fields are typed columns so they can be filtered
and joined cheaply; open-ended fields are Variant.

| Column | Type | Source in `SpanData` |
|--------|------|----------------------|
| `trace_id` | Utf8 (32 hex chars) | `span_context.trace_id()` |
| `span_id` | Utf8 (16 hex chars) | `span_context.span_id()` |
| `parent_span_id` | Utf8, null for a root span | `parent_span_id` |
| `name` | Utf8 | `name` |
| `kind` | Utf8 | `span_kind` |
| `start_time` | Timestamp(ns, UTC) | `start_time` |
| `end_time` | Timestamp(ns, UTC) | `end_time` |
| `duration_ns` | Int64 | derived |
| `status_code` | Utf8 (`unset`, `ok`, `error`) | `status` |
| `status_message` | Utf8, nullable | `status` |
| `service_name` | Utf8 | resource (`set_resource`) |
| `scope_name` | Utf8 | `instrumentation_scope` |
| `attributes` | VARIANT object | `attributes` |
| `events` | VARIANT array of `{name, time, attributes}` | `events` |
| `links` | VARIANT array of `{trace_id, span_id, attributes}` | `links` |
| `resource` | VARIANT object | resource attributes |

Variant columns are built directly with
`parquet_variant_compute::VariantArrayBuilder` (no JSON text in between).
OpenTelemetry attribute values map one to one: string, bool, i64, f64 and
arrays of those. `VariantArray::field(name)` supplies the Arrow field with
the Variant extension type, and `ArrowWriter` with `variant_experimental`
writes the Parquet `VARIANT` annotation.

The columns are **unshredded** (W3).

IDs are hex strings rather than binary so they can be pasted into Jaeger
and read in query results.

### Trace file lifecycle

- Files are named `<trace-dir>/<session start, UTC>-<pid>-<seq>.parquet`.
- A Parquet file is unreadable until its footer is written, so the
  exporter closes the current file and starts the next one after 100,000
  spans or 60 seconds, whichever comes first, and on shutdown.
  A crash loses at most the open file.
- Each `export` call writes one row group.
- The trace directory is created on first write. Old files are never
  deleted automatically.

### Replay

`aaldb replay <files>`:

1. Read the files with a plain (untraced) `SessionContext`.
2. Rebuild a `SpanData` for each row. Every field of `SpanData` is public,
   as are `SpanEvents` and `SpanLinks`, so IDs, parent links, timestamps
   and attribute types round-trip exactly.
3. For each distinct `service_name` / `resource`: build an
   `opentelemetry_otlp::SpanExporter`, call `set_resource`, then
   `export(batch)` directly (no tracer provider involved).

`replay` sends everything in the files it is given and has no filter
options. To replay a subset, select it with SQL into a new Parquet file
first (`COPY (SELECT * FROM 'traces/' WHERE trace_id = '...') TO
'one.parquet'`).

Jaeger then shows the original traces with their original times. Its
search defaults to the last hour, so old traces need a custom time range
or a lookup by trace ID.

### Querying traces from the prompt

Trace files are ordinary Parquet, so the tool can query its own traces:

```sql
SELECT name,
       duration_ns / 1e6 AS ms,
       attributes:['datafusion.metrics.output_rows']::BIGINT AS output_rows
FROM 'traces/'
WHERE trace_id = '...'
ORDER BY start_time;
```

Attribute keys contain dots, so use the bracket form `:['a.b']`. Reading
trace files is itself traced; that is harmless but shows up in later
files.

## Upstream workarounds

Places where the design works around something missing upstream. Each is
a candidate for an upstream issue; see [AGENTS.md](AGENTS.md) for how
these are tracked.

| ID | Workaround | Missing upstream | Where | Ticket |
|----|------------|------------------|-------|--------|
| W1 | Own copy of the REPL loop instead of `exec_from_repl` | No hook on `CliSessionContext` that wraps a whole statement; `exec_and_print` is private | apache/datafusion (`datafusion-cli`) | [datafusion#27950] |
| W2 | One root span per input line, not per statement | No per-statement hook (the hook proposed in the ticket is called once per statement); `split_from_semicolon` is `pub(crate)` | apache/datafusion (`datafusion-cli`) | [datafusion#27950] |
| W3 | Variant columns written unshredded | `VariantArrayBuilder` cannot produce shredded arrays | apache/arrow-rs | [arrow-rs#7895] |
| W4 | Variant columns print as `{metadata, value}` structs at the prompt; wrap in `to_json(...)` | `datafusion-cli`'s result formatter ignores extension types | apache/datafusion (`datafusion-cli`) | None yet |
| W5 | History file is `.history` in the current directory if we reuse upstream behavior | Not configurable in `exec_from_repl` | apache/datafusion (`datafusion-cli`) | None yet (moot while W1 stands) |

[datafusion#27950]: https://github.com/apache/datafusion/issues/27950
[arrow-rs#7895]: https://github.com/apache/arrow-rs/issues/7895

## Verification

1. **Build**: `cargo build` on the pinned versions.
2. **REPL**: `echo "select 1;" | aaldb` prints the result table; `\d` and
   `\q` work.
3. **Capture**: run the `tracing` recipe's query over its `trips.parquet`
   fixture, exit, then check that the span names in the trace file match
   the recipe's expected list plus `query`, all under one `trace_id`.
4. **Variant**: `attributes:['datafusion.metrics.output_rows']::BIGINT`
   returns numbers for operator spans, and another engine (DuckDB) sees
   the columns as Variant.
5. **Replay**: start the Jaeger container from the `tracing` recipe,
   `aaldb replay`, and fetch the trace back by ID from Jaeger's API with
   the same span names and parent links.
6. **Non-blocking**: with the trace directory on a slow or unwritable
   path, queries still return promptly and the failure is reported once.

## To confirm while building

- Object store spans land under the `query` root span in the custom loop.
- `DynamicObjectStoreCatalog` and `TracedObjectStoreRegistry` compose
  (stores registered on demand are still wrapped).
- `FROM '<trace-dir>/'` works with several files, and what happens when
  the directory is empty.
- `ArrowWriter` accepts the `VariantArray` fields as built, with no extra
  schema metadata needed.
- What the exporter should do when a write fails (proposal: log once to
  stderr, drop spans, keep the session running).

## Decisions

| Question | Decision |
|----------|----------|
| Default trace directory | `./traces` in the current directory |
| Tracing by default | Off; opt in with `--trace` |
| File rollover | 100,000 spans or 60 seconds; no automatic deletion |
| Filtering in `replay` | None; pre-filter with SQL |

## Open questions

1. Should the trace directory be pre-registered as a table (for example
   `aaldb.traces`) instead of being queried by path?
