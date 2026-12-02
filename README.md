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

[datafusion-cookbook]: https://github.com/datafusion-contrib/datafusion-cookbook


# Features:

Here are the features of this project and the recipes in the cookbook used to implement them

* SQL CLI for querying local and remote files (DataFusion)
* Support Parquet, CSV, JSON, and Avro files (via DataFusion)
* Support for remote files on S3, GCS, and HTTP (via DataFusion CLI)
* Saves performance tracing spans as Apache Parquet files, and exports them to a collector such as Jaeger (datafusion-tracing)


# Hoped for Future Features
* Auto complete
* Persistent catalog