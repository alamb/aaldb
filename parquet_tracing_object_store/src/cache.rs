//! Bounded, store-scoped Parquet layouts and the DataFusion cache insertion hook.

use std::collections::HashMap;
use std::path::Path as FsPath;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use datafusion_common::TableReference;
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use datafusion_execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion_execution::cache::{Cache, CacheEntryInfo};
use object_store::{ObjectMeta, path::Path};

use crate::layout::Layout;
use crate::snapshot;

/// The store root and object path that identify a cached file.
#[derive(Debug, Clone, Eq, Hash, PartialEq)]
pub(crate) struct Key {
    pub store: String,
    pub path: String,
}

/// One file layout, its object identity, and its cache bookkeeping.
#[derive(Debug, Clone)]
pub(crate) struct Entry {
    // A trailer read alone supplies no object-store metadata.
    pub last_modified: Option<DateTime<Utc>>,
    pub e_tag: Option<String>,
    pub version: Option<String>,
    pub layout: Layout,
    pub used: u64,
    pub updated: u64,
    pub dirty: bool,
    // Persisted layouts are candidates for a put only after this store sees the object.
    pub seen: bool,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// In memory file layouts and shared capacity limit.
#[derive(Debug)]
pub(crate) struct Entries {
    pub files: HashMap<Key, Entry>,
    // capacity, in number of object paths
    pub capacity: usize,
}

impl Entry {
    fn matches_metadata(&self, meta: &ObjectMeta) -> bool {
        self.last_modified == Some(meta.last_modified)
            && self.e_tag == meta.e_tag
            && self.version == meta.version
    }

    fn set_metadata(&mut self, meta: Option<&ObjectMeta>) {
        self.last_modified = meta.map(|m| m.last_modified);
        self.e_tag = meta.and_then(|m| m.e_tag.clone());
        self.version = meta.and_then(|m| m.version.clone());
    }

    fn changed(&mut self) {
        self.used = now();
        self.updated = self.used;
        self.dirty = true;
    }

    pub fn has_ranges(&self) -> bool {
        self.layout.metadata_start.is_some() || self.layout.regions.is_some()
    }
}

impl Entries {
    pub fn insert(&mut self, key: Key, entry: Entry) {
        self.files.insert(key, entry);
        if self.files.len() > self.capacity
            && let Some((oldest, _)) = self
                .files
                .iter()
                .min_by_key(|(_, entry)| (entry.has_ranges() || entry.dirty, entry.used))
        {
            let oldest = oldest.clone();
            self.files.remove(&oldest);
        }
    }
}

/// Stores the most recently used file layouts. Capacity counts object paths.
#[derive(Debug)]
pub struct RangeCache {
    entries: Mutex<Entries>,
}

impl RangeCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(Entries {
                files: HashMap::new(),
                capacity,
            }),
        }
    }

    /// Restore layouts from a snapshot. A missing snapshot starts an empty cache.
    pub fn open(path: &FsPath, capacity: usize) -> parquet::errors::Result<Self> {
        Ok(Self {
            entries: Mutex::new(snapshot::read(path, capacity)?),
        })
    }

    /// Atomically merge this session's layouts with other sessions' snapshots.
    pub fn save(&self, path: &FsPath) -> parquet::errors::Result<()> {
        snapshot::save(path, &self.entries.lock().unwrap())
    }

    /// Wrap the session's metadata cache and forward its ordinary cache operations.
    pub fn observe_puts(self: &Arc<Self>, inner: Arc<FileMetadataCache>) -> Arc<FileMetadataCache> {
        Arc::new(ObservePuts {
            inner,
            ranges: self.clone(),
        })
    }

    pub(crate) fn observe(&self, key: Key, meta: &ObjectMeta) {
        let mut entries = self.entries.lock().unwrap();
        let previously_known = entries
            .files
            .get(&key)
            .is_some_and(|e| e.has_ranges() || e.dirty);
        if let Some(entry) = entries.files.get_mut(&key) {
            entry.seen = true;
            if entry.layout.size == meta.size
                && (entry.last_modified.is_none() || entry.matches_metadata(meta))
            {
                if entry.last_modified.is_none() {
                    entry.set_metadata(Some(meta));
                    entry.changed();
                }
                return;
            }
        } else if !meta
            .location
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
        {
            return;
        }
        entries.insert(
            key,
            Entry {
                last_modified: Some(meta.last_modified),
                e_tag: meta.e_tag.clone(),
                version: meta.version.clone(),
                layout: Layout {
                    size: meta.size,
                    ..Default::default()
                },
                used: now(),
                updated: now(),
                dirty: previously_known,
                seen: true,
            },
        );
    }

    pub(crate) fn lookup(&self, key: &Key) -> Option<Layout> {
        let mut entries = self.entries.lock().unwrap();
        let entry = entries.files.get_mut(key)?;
        entry.used = now();
        entry.dirty |= entry.has_ranges();
        Some(entry.layout.clone())
    }

    pub(crate) fn invalidate(&self, key: &Key) {
        if let Some(entry) = self.entries.lock().unwrap().files.get_mut(key) {
            entry.layout = Layout::default();
            entry.set_metadata(None);
            entry.seen = false;
            entry.changed();
        }
    }

    pub(crate) fn trailer(&self, key: Key, footer: std::ops::Range<u64>) {
        let mut entries = self.entries.lock().unwrap();
        let size = footer.end + parquet::file::FOOTER_SIZE as u64;
        // A payload can contain the trailer magic inside a column. An actual
        // object size observed in this session takes precedence over that hint.
        if entries
            .files
            .get(&key)
            .is_some_and(|e| e.seen && e.last_modified.is_some() && e.layout.size != size)
        {
            return;
        }
        if let Some(entry) = entries.files.get_mut(&key)
            && entry.layout.size == size
        {
            entry.seen = true;
            if entry
                .layout
                .metadata_start
                .is_some_and(|old| old != footer.start)
            {
                entry.layout.regions = None;
                entry.set_metadata(None);
            }
            if entry.layout.metadata_start != Some(footer.start) {
                entry.layout.metadata_start = Some(footer.start);
                entry.changed();
            }
            return;
        }
        entries.insert(
            key,
            Entry {
                last_modified: None,
                e_tag: None,
                version: None,
                layout: Layout {
                    size,
                    metadata_start: Some(footer.start),
                    regions: None,
                },
                used: now(),
                updated: now(),
                dirty: true,
                seen: true,
            },
        );
    }

    fn parsed(&self, path: &Path, value: &CachedFileMetadataEntry) {
        let Some(md) = value
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
        else {
            return;
        };
        let meta = &value.meta;
        let (key, revision) = {
            // UPSTREAM(W11): FileMetadataCache::put omits the store URL. Match the
            // object seen by HEAD/list, or a unique unbound trailer of this size.
            let entries = self.entries.lock().unwrap();
            let mut candidates = entries.files.iter().filter(|(key, e)| {
                e.seen
                    && key.path == path.as_ref()
                    && e.layout.size == value.meta.size
                    && (e.matches_metadata(meta) || e.last_modified.is_none())
            });
            let Some((key, entry)) = candidates.next() else {
                return;
            };
            if candidates.next().is_some() {
                return;
            }
            // Index loading can cause a second put of the same version. The
            // physical byte offsets are already present in the decoded footer.
            if entry.matches_metadata(meta) && entry.layout.regions.is_some() {
                return;
            }
            (key.clone(), entry.updated)
        };
        let mut layout = Layout {
            size: value.meta.size,
            ..Default::default()
        };
        layout.set_regions(md.parquet_metadata());
        let mut entries = self.entries.lock().unwrap();
        if let Some(entry) = entries.files.get_mut(&key)
            && entry.updated == revision
            && (entry.last_modified.is_none() || entry.matches_metadata(meta))
        {
            entry.set_metadata(Some(meta));
            entry.layout.regions = layout.regions;
            entry.changed();
        }
    }
}

/// A DataFusion metadata cache wrapper that records layouts on insertion.
struct ObservePuts {
    inner: Arc<FileMetadataCache>,
    ranges: Arc<RangeCache>,
}

impl Cache<Path, CachedFileMetadataEntry> for ObservePuts {
    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        self.ranges.parsed(key, &value);
        self.inner.put(key, value)
    }
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.get(key)
    }
    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.remove(key)
    }
    fn contains_key(&self, key: &Path) -> bool {
        self.inner.contains_key(key)
    }
    fn len(&self) -> usize {
        self.inner.len()
    }
    fn clear(&self) {
        self.inner.clear()
    }
    fn name(&self) -> String {
        self.inner.name()
    }
    fn cache_limit(&self) -> usize {
        self.inner.cache_limit()
    }
    fn update_cache_limit(&self, limit: usize) {
        self.inner.update_cache_limit(limit)
    }
    fn cache_ttl(&self) -> Option<Duration> {
        self.inner.cache_ttl()
    }
    fn update_cache_ttl(&self, ttl: Option<Duration>) {
        self.inner.update_cache_ttl(ttl)
    }
    fn drop_table_entries(&self, table: &TableReference) -> datafusion_common::Result<()> {
        self.inner.drop_table_entries(table)
    }
    fn list_entries(
        &self,
    ) -> datafusion_common::HashMap<Path, CacheEntryInfo<CachedFileMetadataEntry>> {
        self.inner.list_entries()
    }
}
