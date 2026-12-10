# aaldb --help

```text
Query local and remote files with DataFusion and trace SQL execution

Usage: aaldb [OPTIONS]
       aaldb <COMMAND>

Commands:
  replay  Send saved Parquet traces to the OTLP collector
  help    Print this message or the help of the given subcommand(s)

Options:
  -c <SQL>               Run SQL and exit (repeatable)
  -f <FILE>              Run a SQL file and exit
      --trace[=<TRACE>]  Start with query tracing enabled (toggle with \tracing during the session) [default: true] [possible values: true, false]
      --trace-dir <DIR>  Directory for saved traces [default: ./traces]
      --otlp             Send live spans to OTEL_EXPORTER_OTLP_ENDPOINT (default http://localhost:4317)
  -h, --help             Print help
  -V, --version          Print version
```
