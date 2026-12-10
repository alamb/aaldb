# aaldb: Andrew Lamb's Personal Database

[alamb]'s personal project / showcase for building a personal analytic system
using [Apache DataFusion] and its ecosystem via [datafusion-cookbook].

DataFusion is part of the [composable data systems] trend of building a custom
analytic system by combining open source components, which has been turbocharged 
with the advent of coding agents.

This crate also serves as a playground for DataFusion and related crates and a
way to test the recipes and refine requirements upstream.

## Getting started

Install the CLI from this checkout with `cargo install --path . --locked`.
Run `aaldb` to start the prompt. End SQL input with a semicolon, use `\?`
for prompt commands, and use `\q` to quit. The interactive prompt saves
history in `.history` in the current directory.

```shell
aaldb -c "SELECT 1 AS answer"
aaldb -f query.sql
echo "SELECT 1;" | aaldb
aaldb -c "SELECT sum(x) FROM generate_series(1, 1000) AS t(x)"
aaldb --trace=false -c "SELECT name, duration_ns FROM 'traces/' ORDER BY start_time"
```

See [USAGE.md](USAGE.md) for command-line help and [TRACING.md](TRACING.md)
for the trace schema, SQL examples, and collector replay.

To explore S3 query performance with a public dataset, see [TextBench on S3](benchmarks/textbench/README.md).

## Features

Here are the features of this project and corresponding cookbook recipes used to implement them

### Full featured REPL / CLI for querying local and remote files
* SQL CLI and interactive prompt (REPL) for querying local and remote files 
* Support Parquet, CSV, JSON, and Avro files
* Support for remote files on S3, GCS, and HTTP
* Support for semi-structured (e.g. JSON) data via Variant columns
* Inspect local Parquet files and session caches with the [DataFusion CLI table functions](https://datafusion.apache.org/versions/56.0.0/user-guide/cli/functions.html).

recipes: [`base`], [`cli`], [`repl`], [`variant`]

### Tracing and Performance Analysis

* By default, aaldb records a performance trace of each SQL input in Parquet files under `./traces`. Enter `\tracing` to pause or resume capture in the same session.
* Saved traces can be queried with SQL, and replayed into a collector such as Jaeger for later analysis (`aaldb replay`)
* With `--otlp`, sends spans live to a collector such as Jaeger

recipes: [`tracing`], [`variant`]

## Design

Here is the high level design (source [architecture.monojson](images/architecture.monojson)):

```text
          ┌────────────────────────────────────────────────────────────────────────────┐                      
          │ aaldb                                                                      │                      
          │                                                                            │                      
          │  ┌──────────────────────────────────────────────────────────────────────┐  │                      
          │  │                                 REPL                                 │  │                      
  SQL     │  │                           (datafusion-cli)                           │  │                      
      ───▶│  └──────────────────────────────────────────────────────────────────────┘  │                      
          │                                      │                                     │                      
          │                                      ▼                                     │                      
          │  ┌──────────────────────────────────────────────────────────────────────┐  │         Data files   
          │  │ DataFusion (SessionContext)                                          │  │        Parquet CSV   
          │  │                                                                      │  │─────▶   JSON Avro    
          │  │  ┌──────────────────────────────┐  ┌──────────────────────────────┐  │  │        S3 GCS HTTP   
          │  │  │      datafusion-variant      │  │      datafusion-tracing      │  │  │                      
          │  │  │     (Variant functions)      │  │ (planning + operator spans)  │  │  │                      
          │  │  └──────────────────────────────┘  └──────────────────────────────┘  │  │                      
          │  │                                                                      │  │                      
          │  │  ┌──────────────────────────────┐                                    │  │                      
          │  │  │  instrumented-object-store   │                                    │  │                      
          │  │  │ (object store request spans) │                                    │  │                      
          │  │  └──────────────────────────────┘                                    │  │                      
          │  └──────────────────────────────────────────────────────────────────────┘  │                      
          │                                                                            │                      
          └────────────────────────────────────────────────────────────────────────────┘                      
                                │                                 │                                           
                                │                                 │                                           
                                ▼             replay              ▼                                           
                    ┌──────────────────────┐          ┌──────────────────────┐                                
                    │   traces/*.parquet   │ ─ ─ ─ ─ ▶│    Jaeger (OTLP)     │                                
                    └──────────────────────┘          └──────────────────────┘                                                          
```

Known upstream limitations and their tickets are tracked in [WORKAROUNDS.md](WORKAROUNDS.md).

## Roadmap
* Auto complete
* Persistent catalog



[alamb]: https://github.com/alamb
[Apache DataFusion]: https://datafusion.apache.org/
[composable data systems]: https://www.vldb.org/pvldb/vol16/p2679-pedreira.pdf
[datafusion-cookbook]: https://github.com/datafusion-contrib/datafusion-cookbook
[`base`]: https://github.com/datafusion-contrib/datafusion-cookbook/blob/main/recipes/base.md
[`cli`]: https://github.com/datafusion-contrib/datafusion-cookbook/blob/main/recipes/cli.md
[`repl`]: https://github.com/datafusion-contrib/datafusion-cookbook/blob/main/recipes/repl.md
[`tracing`]: https://github.com/datafusion-contrib/datafusion-cookbook/blob/main/recipes/tracing.md
[`variant`]: https://github.com/datafusion-contrib/datafusion-cookbook/blob/main/recipes/variant.md


