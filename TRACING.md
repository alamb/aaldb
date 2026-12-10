# Query tracing

aaldb saves query spans in `./traces` by default, including the SQL text on
each `query` span. This applies to interactive, piped, `-c`, and `-f` inputs.
Use `aaldb --trace=false` to start with capture off.

Enter `\tracing` on its own line to toggle capture for subsequent inputs.
The command prints the new state. Tables and cached Parquet metadata stay
available across toggles. Use `\flush` in either state to publish spans
already collected.

## Query saved traces

In a traced session, use the prompt command `\flush` to publish the spans
from the previous input. Then query the directory by path.

```sql
SELECT trace_id, start_time, attributes:sql::VARCHAR AS sql
FROM 'traces/'
WHERE name = 'query'
ORDER BY start_time DESC;

SELECT name, duration_ns / 1e6 AS ms,
       attributes:['datafusion.metrics.output_rows']::VARCHAR::BIGINT AS output_rows
FROM 'traces/'
WHERE trace_id = 'paste-trace-id-here'
ORDER BY start_time;
```

The brackets treat the dotted attribute name as one key. The tracing crate
emits row counts as strings. The first cast extracts the string, and the
second converts it to a number. Use `to_json(attributes)` to display the
whole object. See [WORKAROUNDS.md](WORKAROUNDS.md).

## File format

Each Parquet row represents one completed OpenTelemetry span.

| Column | Type | Contents |
|--------|------|----------|
| `trace_id` | UTF-8 | 32 hexadecimal digits, shared by spans in the same trace |
| `span_id` | UTF-8 | 16 hexadecimal digits |
| `parent_span_id` | UTF-8, nullable | Parent ID, null for a root |
| `name` | UTF-8 | Span name |
| `kind` | UTF-8 | internal, client, server, producer, or consumer |
| `start_time`, `end_time` | Timestamp(ns, UTC) | Original span times |
| `duration_ns` | Int64 | End time minus start time in nanoseconds |
| `status_code` | UTF-8 | unset, ok, or error |
| `status_message` | UTF-8, nullable | Error description |
| `service_name` | UTF-8 | Resource attribute `service.name` (`aaldb` during capture) |
| `scope_name` | UTF-8 | Instrumentation scope name |
| `attributes` | VARIANT object | Span attributes |
| `events` | VARIANT array | Objects with `name`, `time` (Unix epoch nanoseconds) and `attributes` |
| `links` | VARIANT array | Objects with `trace_id`, `span_id` and `attributes` |
| `resource` | VARIANT object | Resource attributes, including the service name |

The four Variant columns carry the Parquet VARIANT logical annotation and
are unshredded. Attribute values retain their string, boolean, signed integer,
double, or array representation. Empty arrays carry no element type in
Variant or on the OTLP wire.

## File lifecycle

The first exported batch creates the directory. The exporter writes row
groups in the background and publishes each file once its footer is complete.
Files are named `<session-start-UTC>-<pid>-<sequence>.parquet`. Publication
happens at 100,000 spans, 60 seconds after a file opens, on `\flush`, or on
normal exit. Each export batch forms a row group, split at file boundaries.

Each exporter has a queue of 65,536 spans. An overflowing queue can drop
spans. A crash can lose queued spans and the in-progress file. Published files
remain until you remove them. If a local write fails, aaldb reports the error
once and disables file capture for the session. SQL execution continues.

## Live export and replay

`--otlp` also streams spans to an OTLP/gRPC collector when tracing is enabled. 
Both live export and replay use
`OTEL_EXPORTER_OTLP_ENDPOINT`, which defaults to `http://localhost:4317`.

To load saved spans into a collector such as Jaeger:

```sh
aaldb replay traces/*.parquet
```

Replay reads every supplied file in an untraced session and sends its spans
with their saved resource, IDs, parent links, events, attributes and times.
Look up a trace by ID or select a search window that includes its original
start time in Jaeger. To send a subset, first write the desired rows to a
separate file.

```sql
COPY (SELECT * FROM 'traces/' WHERE trace_id = 'paste-trace-id-here')
TO 'one.parquet' STORED AS PARQUET;
```

Then run `aaldb replay one.parquet`.
