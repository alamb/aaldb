use super::*;
use datafusion_execution::cache::{
    cache_manager::CachedFileMetadataEntry, default_cache::DefaultCache,
};
use object_store::{GetRange, ObjectStoreExt, memory::InMemory};
use parquet::{
    data_type::Int32Type,
    file::{
        metadata::ParquetMetaData,
        properties::{BloomFilterPosition, EnabledStatistics, WriterProperties},
        writer::SerializedFileWriter,
    },
    schema::parser::parse_message_type,
};
use std::sync::Mutex;
use tracing::{
    Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{Layer, prelude::*};

fn fixture() -> (Bytes, Arc<ParquetMetaData>) {
    let schema = parse_message_type(
        "message t {
        REQUIRED INT32 S1; REQUIRED INT32 S2; REQUIRED INT32 S3; REQUIRED INT32 S4;
    }",
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
        .set_bloom_filter_for_dictionary_encoded_chunks(true)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut bytes = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::new(props)).unwrap();
    for _ in 0..2 {
        let mut group = writer.next_row_group().unwrap();
        while let Some(mut col) = group.next_column().unwrap() {
            col.typed::<Int32Type>()
                .write_batch(&[1, 2, 3], None, None)
                .unwrap();
            col.close().unwrap();
        }
        group.close().unwrap();
    }
    let metadata = writer.close().unwrap();
    (bytes.into(), Arc::new(metadata))
}

#[test]
fn partial_disjoint_and_coalesced_reads() {
    let (bytes, md) = fixture();
    let first = md.row_group(0);
    let second = md.row_group(1);
    let mut layout = Layout {
        size: bytes.len() as u64,
        ..Default::default()
    };
    layout.set_regions(&md);
    let describe = |ranges: &[Range<u64>]| layout.describe(ranges);
    let byte_at = |offset: i64| offset as u64..offset as u64 + 1;
    let s1 = first.column(0);
    let s2 = first.column(1);
    let s4 = first.column(3);
    let s1_next = second.column(0);
    let s2_page = byte_at(s2.data_page_offset());
    let s4_page = byte_at(s4.data_page_offset());
    assert_eq!(
        describe(&[s4_page, s2_page.clone(), s2_page]).as_deref(),
        Some("2B DataPages for 2 columns: S2, S4, 1 Row Group: 0")
    );
    assert_eq!(
        describe(std::slice::from_ref(
            &(s4.data_page_offset() as u64..s1_next.data_page_offset() as u64 + 1)
        ))
        .as_deref(),
        Some(concat!(
            "188B BloomFilter for 4 columns: S1, S2, S3, S4, 1 Row Group: 0; ",
            "21B DataPages for 1 column: S4, 1 Row Group: 0; ",
            "26B DictionaryPage for 1 column: S1, 1 Row Group: 1; ",
            "1B DataPages for 1 column: S1, 1 Row Group: 1"
        ))
    );
    for (range, expected) in [
        (
            byte_at(s1_next.bloom_filter_offset().unwrap()),
            "BloomFilter for 1 column: S1, 1 Row Group: 1",
        ),
        (
            s1.column_index_range().unwrap(),
            "ColumnIndex for 1 column: S1, 1 Row Group: 0",
        ),
        (
            s1.offset_index_range().unwrap(),
            "OffsetIndex for 1 column: S1, 1 Row Group: 0",
        ),
        (
            s1.dictionary_page_offset().unwrap() as u64..s1.data_page_offset() as u64,
            "DictionaryPage for 1 column: S1, 1 Row Group: 0",
        ),
    ] {
        assert_eq!(
            describe(std::slice::from_ref(&range)).unwrap(),
            format!("{}B {expected}", range.end - range.start)
        );
    }
    assert!(describe(&[]).is_none());
    assert!(describe(std::slice::from_ref(&(0..4))).is_none());
}

#[test]
fn groups_by_full_column_list_before_abbreviating() {
    let mut regions = Vec::new();
    let mut reads = Vec::new();
    for group in 0..11 {
        for column in 0..12 {
            let offset = regions.len() as u64;
            let range = offset..offset + 1;
            // Both 11-column selections display the same first and last five.
            let skipped = if group == 1 { 5 } else { 6 };
            if column != skipped {
                reads.push(range.clone());
            }
            regions.push(layout::Region {
                range,
                group,
                kind: 1,
                column: format!("c{column}").into(),
            });
        }
    }
    let layout = Layout {
        size: regions.len() as u64 + 8,
        regions: Some(regions.into()),
        ..Default::default()
    };
    let columns = "ColumnIndex for 11 columns: c0, c1, c2, c3, c4, ..., c7, c8, c9, c10, c11";
    assert_eq!(
        layout.describe(&reads).unwrap(),
        format!(
            "110B {columns}, 10 Row Groups: 0, 2, 3, 4, 5, 6, 7, 8, 9, 10; 11B {columns}, 1 Row Group: 1"
        )
    );
    let first_ten = 0..10;
    assert_eq!(
        layout.describe(std::slice::from_ref(&first_ten)).as_deref(),
        Some(
            "10B ColumnIndex for 10 columns: c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, 1 Row Group: 0"
        )
    );
}

#[test]
fn sizes_count_only_the_requested_bytes_in_each_region() {
    let layout = Layout {
        size: 3_000_000_008,
        regions: Some(
            vec![layout::Region {
                range: 1_000..3_000_000_000,
                group: 0,
                kind: 1,
                column: "x".into(),
            }]
            .into(),
        ),
        ..Default::default()
    };
    for (reads, size) in [
        (vec![100..1_500, 1_300..1_750, 2_000..2_500], "1.25KB"),
        (vec![0..80_001_000, 1_000..2_000], "80MB"),
        (vec![0..1_250_001_000, 1_000..2_000], "1.25GB"),
    ] {
        assert_eq!(
            layout.describe(&reads).unwrap(),
            format!("{size} ColumnIndex for 1 column: x, 1 Row Group: 0")
        );
    }
}

#[test]
fn footer_fetch_takes_precedence_only_when_a_range_reaches_eof() {
    let (bytes, md) = fixture();
    let size = bytes.len() as u64;
    let data = md.row_group(0).column(0).data_page_offset() as u64;
    let mut layout = Layout {
        size,
        ..Default::default()
    };
    layout.set_regions(&md);
    let full = 0..size;
    let multi = [size - 1..size + 1, data..data + 1];
    for ranges in [std::slice::from_ref(&full), &multi[..]] {
        assert_eq!(layout.describe(ranges).as_deref(), Some("footer fetch"));
    }
    assert_eq!(
        layout
            .describe(std::slice::from_ref(&(size - 8..size - 1)))
            .as_deref(),
        Some("Metadata Footer")
    );
    assert!(!layout::reaches_eof(&[size..size, size..size + 1], size));
    assert!(!layout::reaches_eof(std::slice::from_ref(&(0..1)), 0));
}

#[test]
fn cold_footer_detection_requires_a_plausible_final_trailer() {
    let range = 100..108;
    let inferred_size = |bytes: &'static [u8]| {
        layout::metadata_range(std::slice::from_ref(&range), &[Bytes::from_static(bytes)])
    };
    assert_eq!(inferred_size(b"\x10\0\0\0PAR1"), Some(84..100));
    assert_eq!(inferred_size(b"\x10\0\0\0PARE"), Some(84..100));
    assert_eq!(None, inferred_size(b"PAR1"));
    assert_eq!(None, inferred_size(b"\0\0\0\0PAR1"));
    assert_eq!(None, inferred_size(b"\xff\xff\xff\xffPAR1"));
    assert_eq!(None, inferred_size(b"abcdefgh"));
    assert_eq!(
        None,
        layout::metadata_range(
            &[200..201, range],
            &[
                Bytes::from_static(b"x"),
                Bytes::from_static(b"\x10\0\0\0PAR1")
            ]
        )
    );
}

// Record calls seen by an instrumented underlying store, and field values on
// the wrapper's request spans. This also catches accidental HEADs or split reads.
#[derive(Default)]
struct Observations {
    calls: Vec<String>,
    labels: Vec<String>,
}

impl Visit for Observations {
    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "parquet_info" {
            self.labels.push(value.to_owned());
        }
    }
}

/// A tracing subscriber layer that collects request labels and inner store calls.
struct Capture(Arc<Mutex<Observations>>);

impl<S: Subscriber> Layer<S> for Capture {
    fn on_new_span(
        &self,
        attrs: &Attributes<'_>,
        _: &Id,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut obs = self.0.lock().unwrap();
        if attrs.metadata().name() == "parquet.request" {
            attrs.record(&mut *obs);
        } else {
            obs.calls.push(attrs.metadata().name().to_owned());
        }
    }

    fn on_record(&self, _: &Id, fields: &Record<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        fields.record(&mut *self.0.lock().unwrap());
    }
}

#[tokio::test]
async fn reads_use_the_registered_cache_and_one_inner_call() {
    let (bytes, md) = fixture();
    let path = Path::from("test.parquet");
    let memory = InMemory::new();
    memory.put(&path, bytes.clone().into()).await.unwrap();
    let meta = memory.head(&path).await.unwrap();
    let size = meta.size;
    let suffix = || GetOptions {
        range: Some(GetRange::Suffix(8)),
        ..Default::default()
    };
    let inner = instrumented_object_store::instrument_object_store(Arc::new(memory), "inner");
    let cache: Arc<FileMetadataCache> = Arc::new(DefaultCache::new(1024 * 1024));
    let store = ParquetTracingStore::new(inner.clone(), cache.clone());
    let observed = Arc::new(Mutex::new(Observations::default()));
    let subscriber = tracing_subscriber::registry().with(Capture(observed.clone()));
    let _guard = tracing::subscriber::set_default(subscriber);

    let group = md.row_group(1);
    let offsets = [1, 3].map(|i| group.column(i).data_page_offset() as u64);
    let ranges = offsets.map(|o| o..o + 1);
    let baseline = inner.get_ranges(&path, &ranges).await.unwrap();
    let baseline_calls = std::mem::take(&mut observed.lock().unwrap().calls);
    assert_eq!(baseline_calls, ["get_ranges"]);

    store.get_opts(&path, suffix()).await.unwrap();
    let tail = size - 8..size;
    let read = store
        .get_ranges(&path, &[tail, ranges[0].clone()])
        .await
        .unwrap();
    assert_eq!(read[0], bytes.slice(bytes.len() - 8..));
    let cached = Arc::new(CachedParquetMetaData::new(md));
    cache.put(
        &path,
        CachedFileMetadataEntry::new(meta.clone(), cached.clone()),
    );
    let result = store.get_opts(&path, suffix()).await.unwrap();
    assert_eq!(result.range, size - 8..size);
    assert_eq!(
        result.bytes().await.unwrap(),
        bytes.slice(bytes.len() - 8..)
    );
    store.head(&path).await.unwrap();
    assert_eq!(store.get_ranges(&path, &ranges).await.unwrap(), baseline);
    // A different store can cache another object under the same key.
    let other_store = InMemory::new();
    other_store.put(&path, Bytes::new().into()).await.unwrap();
    other_store.put(&path, bytes.into()).await.unwrap();
    let other_meta = other_store.head(&path).await.unwrap();
    cache.put(&path, CachedFileMetadataEntry::new(other_meta, cached));
    store.get_range(&path, ranges[0].clone()).await.unwrap();
    cache.remove(&path);
    assert_eq!(store.get_ranges(&path, &ranges).await.unwrap(), baseline);
    assert!(store.get(&Path::from("missing")).await.is_err());

    let obs = observed.lock().unwrap();
    assert_eq!(
        obs.calls,
        [
            "get_opts",
            "get_ranges",
            "get_opts",
            "get_opts",
            "get_ranges",
            "get_opts",
            "get_ranges",
            "get_opts"
        ]
    );
    assert_eq!(
        obs.labels,
        [
            "footer fetch",
            "footer fetch",
            "footer fetch",
            NO_INFO,
            "2B DataPages for 2 columns: S2, S4, 1 Row Group: 1",
            NO_INFO,
            NO_INFO,
            NO_INFO
        ]
    );
}

#[tokio::test]
async fn parsed_layout_survives_metadata_eviction_and_restart() {
    let (bytes, md) = fixture();
    let path = Path::from("logs/part.parquet");
    let memory = Arc::new(InMemory::new());
    memory.put(&path, bytes.into()).await.unwrap();
    let ranges = Arc::new(RangeCache::new(2));
    let tiny = ranges.observe_puts(Arc::new(DefaultCache::new(1)));
    let store =
        ParquetTracingStore::with_range_cache(memory.clone(), ranges.clone(), "s3://logs".into());
    let meta = store.head(&path).await.unwrap();
    let tail = meta.size - 8..meta.size;
    store
        .get_ranges(&path, std::slice::from_ref(&tail))
        .await
        .unwrap();
    let page = md.row_group(0).column(0).offset_index_range().unwrap();
    tiny.put(
        &path,
        CachedFileMetadataEntry::new(meta.clone(), Arc::new(CachedParquetMetaData::new(md))),
    );
    assert!(tiny.get(&path).is_none());

    let key = Key {
        store: "s3://logs".into(),
        path: path.to_string(),
    };
    let describe = |cache: &RangeCache| {
        cache
            .lookup(&key)
            .unwrap()
            .describe(std::slice::from_ref(&page))
    };
    let expected = format!(
        "{}B OffsetIndex for 1 column: S1, 1 Row Group: 0",
        page.end - page.start
    );
    assert_eq!(describe(&ranges).as_deref(), Some(expected.as_str()));

    let dir = tempfile::tempdir().unwrap();
    let snapshot = dir.path().join("ranges.parquet");
    ranges.save(&snapshot).unwrap();
    let restored = RangeCache::open(&snapshot, 2).unwrap();
    assert_eq!(describe(&restored).as_deref(), Some(expected.as_str()));
    assert!(
        restored
            .lookup(&Key {
                store: "s3://other".into(),
                ..key.clone()
            })
            .is_none()
    );
    let original_size = meta.size;
    restored.observe(key.clone(), &meta);
    restored.trailer(key.clone(), 4..16);
    assert_eq!(restored.lookup(&key).unwrap().size, original_size);
    let mut replaced = meta;
    replaced.e_tag = Some("different version, same size".into());
    restored.observe(key.clone(), &replaced);
    assert!(describe(&restored).is_none());
    restored.save(&snapshot).unwrap();
    assert!(describe(&RangeCache::open(&snapshot, 2).unwrap()).is_none());
}

#[test]
fn concurrent_sessions_merge_and_evict_least_recently_used_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ranges.parquet");
    let key = |name: &str| Key {
        store: "file://".into(),
        path: name.into(),
    };
    let first = RangeCache::open(&path, 2).unwrap();
    let second = RangeCache::open(&path, 2).unwrap();
    first.trailer(key("one"), 8..16);
    second.trailer(key("two"), 12..16);
    second.save(&path).unwrap();
    first.save(&path).unwrap();

    assert!(
        crate::snapshot::read(&path, 2)
            .unwrap()
            .files
            .contains_key(&key("two"))
    );
    let both = RangeCache::open(&path, 2).unwrap();
    assert!(both.lookup(&key("one")).is_some());
    both.trailer(key("three"), 10..16);
    assert!(both.lookup(&key("two")).is_none());
    both.save(&path).unwrap();
    let restored = RangeCache::open(&path, 2).unwrap();
    assert!(restored.lookup(&key("two")).is_none());
    assert!(restored.lookup(&key("one")).is_some());
    assert!(restored.lookup(&key("three")).is_some());
}

#[tokio::test]
async fn ambiguous_puts_do_not_cross_buckets_and_overwrites_forget_ranges() {
    let (bytes, md) = fixture();
    let path = Path::from("logs/part.parquet");
    let memory = Arc::new(InMemory::new());
    memory.put(&path, bytes.clone().into()).await.unwrap();
    let ranges = Arc::new(RangeCache::new(4));
    let cache = ranges.observe_puts(Arc::new(DefaultCache::new(1)));
    let store = |bucket: &str| {
        ParquetTracingStore::with_range_cache(memory.clone(), ranges.clone(), bucket.into())
    };
    let first = store("s3://first");
    let second = store("s3://second");
    let meta = first.head(&path).await.unwrap();
    second.head(&path).await.unwrap();
    let metadata =
        CachedFileMetadataEntry::new(meta.clone(), Arc::new(CachedParquetMetaData::new(md)));
    cache.put(&path, metadata.clone());
    let key = |bucket: &str| Key {
        store: bucket.into(),
        path: path.to_string(),
    };
    assert!(ranges.lookup(&key("s3://first")).unwrap().regions.is_none());
    assert!(
        ranges
            .lookup(&key("s3://second"))
            .unwrap()
            .regions
            .is_none()
    );

    let mut other = meta;
    other.e_tag = Some("another object".into());
    ranges.observe(key("s3://second"), &other);
    cache.put(&path, metadata);
    assert!(ranges.lookup(&key("s3://first")).unwrap().regions.is_some());
    assert!(
        ranges
            .lookup(&key("s3://second"))
            .unwrap()
            .regions
            .is_none()
    );
    first.put(&path, bytes.into()).await.unwrap();
    assert!(ranges.lookup(&key("s3://first")).unwrap().regions.is_none());
}

#[test]
fn snapshot_round_trips_object_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ranges.parquet");
    let key = |path: &str| Key {
        store: "s3://bucket".into(),
        path: format!("{path}.parquet"),
    };
    let meta = ObjectMeta {
        location: Path::from("known.parquet"),
        size: 100,
        last_modified: "2026-03-15T17:44:11.123456789Z".parse().unwrap(),
        e_tag: Some(r#""a tag with quotes""#.to_owned()),
        version: Some("version 1".into()),
    };
    let cache = RangeCache::new(2);
    cache.observe(key("known"), &meta);
    cache.trailer(key("known"), 20..92);
    cache.trailer(key("unknown"), 20..92);
    cache.save(&path).unwrap();
    let entries = crate::snapshot::read(&path, 2).unwrap();
    let known = &entries.files[&key("known")];
    assert_eq!(known.last_modified, Some(meta.last_modified));
    assert_eq!(known.e_tag, meta.e_tag);
    assert_eq!(known.version, meta.version);
    let unknown = &entries.files[&key("unknown")];
    assert_eq!(unknown.last_modified, None);
    assert_eq!(unknown.e_tag, None);
    assert_eq!(unknown.version, None);
    assert_eq!(entries.files[&key("known")].layout.metadata_start, Some(20));
}

#[test]
fn snapshot_reads_file_regions_across_arrow_batches() {
    use crate::cache::{Entries, Entry};
    use crate::layout::Region;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ranges.parquet");
    let key = Key {
        store: "file://".into(),
        path: "many.parquet".into(),
    };
    let column = Arc::<str>::from("x");
    let regions: Vec<_> = (0..5_000)
        .map(|i| Region {
            range: i..i + 1,
            kind: 4,
            group: i as usize,
            column: column.clone(),
        })
        .collect();
    let entry = Entry {
        layout: Layout {
            size: 5_100,
            metadata_start: Some(5_000),
            regions: Some(regions.into()),
        },
        last_modified: None,
        e_tag: None,
        version: None,
        used: 1,
        updated: 1,
        dirty: true,
        seen: false,
    };
    let entries = Entries {
        files: [(key.clone(), entry)].into(),
        capacity: 1,
    };
    crate::snapshot::save(&path, &entries).unwrap();
    let restored = RangeCache::open(&path, 1).unwrap().lookup(&key).unwrap();
    let regions = restored.regions.unwrap();
    assert_eq!(regions.len(), 5_000);
    for (i, region) in regions.iter().enumerate() {
        assert_eq!(region.group, i);
        assert_eq!(region.range, i as u64..i as u64 + 1);
        assert_eq!(region.column, column);
    }
}
