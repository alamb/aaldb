# TextBench on S3

You can query the public TextBench Parquet files directly from S3 with aaldb.

The dataset contains synthetic OpenTelemetry logs. For the dataset description
and upstream benchmark queries, see [ClickHouse/TextBench](https://github.com/ClickHouse/TextBench).

Start `aaldb` and register the dataset in the current session.

```sql
CREATE EXTERNAL TABLE text_bench
STORED AS PARQUET
LOCATION 's3://public-pme/text_bench/'
OPTIONS (
  'aws.region' 'eu-west-3',
  'aws.skip_signature' 'true',
  'aws.access_key_id' 'anonymous',
  'aws.secret_access_key' 'anonymous'
);
```

Each file's metadata requires 85MB of memory, so to store all 100 files worth of metadata, you need a large metadata cache (around 5GB):

```sql
-- UPSTREAM(W9): Remove this override when the default cache can retain the dataset's metadata.
SET datafusion.runtime.metadata_cache_limit = '6G';
SHOW datafusion.runtime.metadata_cache_limit;
```
When timing queries, register the table once and run them in the same session.

```sql
DESCRIBE text_bench;
SELECT "ServiceName" FROM text_bench LIMIT 1;
```

Check which files have cached Parquet metadata and how often each entry has
been reused. Run this in the same session as the scan.

```sql
SELECT path, metadata_size_bytes, hits FROM metadata_cache() ORDER BY path;
```

See [TRACING.md](../TRACING.md) for more information

## Testing with a smaller dataset

Creating a smaller dataset is useful for testing and debugging. You can use the following SQL to create a smaller dataset with 2 files:

```sql
CREATE EXTERNAL TABLE text_bench
STORED AS PARQUET
LOCATION 's3://public-pme/text_bench/part_000.parquet'
OPTIONS (
  'aws.region' 'eu-west-3',
  'aws.skip_signature' 'true',
  'aws.access_key_id' 'anonymous',
  'aws.secret_access_key' 'anonymous'
);
```