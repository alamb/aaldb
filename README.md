# aaldb: Andrew Lamb's Personal Database

This is a personal project of [alamb] to showcase building a personal analytic
system using [Apache DataFusion] and its ecosystem, and the
[datafusion-cookbook] of recipes for building such systems.

DataFusion is part of the [composable data systems] trend where you build a
custom analytic system by combining open source components. This trend has
accelerated with the advent of coding agents that make it easier than ever to
assemble such systems.

This crate also serves as a playground for DataFusion and related crates and a
way to test the recipes and refine requirements upstream.



## Features:

Here are the features of this project and corresponding cookbook recipes used to implement them

### Full featured REPL / CLI for querying local and remote files
* SQL CLI and interactive prompt (REPL) for querying local and remote files 
* Support Parquet, CSV, JSON, and Avro files
* Support for remote files on S3, GCS, and HTTP
* Support for semi-structured (e.g. JSON) data via Variant columns

recipes: [`base`], [`cli`], [`repl`], [`variant`]

### Tracing and Performance Analysis

* `--trace`, records a performance trace of each statement and saves the spans as Apache Parquet files with Variant columns
* Saved traces can be queried with SQL, and replayed into a collector such as Jaeger for later analysis (`aaldb replay`)
* With `--otlp`, sends spans live to a collector such as Jaeger

recipes: [`tracing`], [`variant`]

## Design

See [DESIGN.md](DESIGN.md) for how these are built.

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


