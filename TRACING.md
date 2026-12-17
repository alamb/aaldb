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

## Parquet object-store requests

The `parquet_info` span attribute describes the parts of a file that a request reads.
For each region kind, row groups that read the same columns share one label.
Each label starts with the requested bytes that overlap those regions, counting
bytes in overlapping request ranges once. Sizes use B, KB, MB, or GB in decimal
units. For example, `1.25KB ColumnIndex for 2 columns: x, y, 3 Row Groups: 0, 4, 5`.
Column and row-group counts precede their lists. Column names appear in schema
order and row group IDs in ascending order. Lists of up to ten entries appear
in full. Longer lists show the first five and last five separated by `...`.
Join the span to its parent to see the requested byte ranges.

```sql
SELECT parent.name, parent.attributes:['object_store.ranges']::VARCHAR AS ranges,
       child.attributes:parquet_info::VARCHAR AS parquet_info
FROM 'traces/' child JOIN 'traces/' parent
  ON child.trace_id = parent.trace_id AND child.parent_span_id = parent.span_id
WHERE child.name = 'parquet.request' AND parent.name LIKE '%.get_ranges'
ORDER BY child.start_time;
```

### Parquet range cache

Information about the file layouts are loaded from an internal cache stored in
`./.aaldb/parquet-ranges.parquet` The cache is populated when the file's
metadata is completely parsed the first time, so for the first reads of the
file, page-index fetch spans may report `NO INFO AVAILABLE`. Subsequent requests
use the saved ranges.

A missing snapshot starts an empty cache. If an existing snapshot cannot be read,
aaldb reports the error and exits before executing SQL.

The cache holds up to 1,000 object paths and evicts least recently used layouts.
To inspect a saved layout, run:

```sql
SELECT store, path, kind, "start", "end", row_group, "column"
FROM '.aaldb/parquet-ranges.parquet'
ORDER BY "start";
```

Keys include the store root and full object path. HEAD, LIST and GET responses
supply the size, modification time, ETag and version used to detect replacements.
A range read alone carries no object version, so it can temporarily use an old
layout after an external overwrite. DataFusion's metadata insertion hook supplies
a store-relative path. If multiple observed stores match an insertion, the tracer
skips that layout update.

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

Run the following command to replay all saved spans from the current directory's
`./traces` folder into a collector such as Jaeger.

```sh
aaldb replay
```

You can also pass one or more files or directories as arguments.
Replay reads them in an untraced session and sends their spans
with their saved resource, IDs, parent links, events, attributes and times.
After a successful replay, aaldb prints the number of distinct trace IDs across
all inputs to stdout.
Look up a trace by ID or select a search window that includes its original
start time in Jaeger. To send a subset, first write the desired rows to a
separate file.

```sql
COPY (SELECT * FROM 'traces/' WHERE trace_id = 'paste-trace-id-here')
TO 'one.parquet' STORED AS PARQUET;
```

Then run `aaldb replay one.parquet`.
