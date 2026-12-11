//! Object-store request spans annotated with Parquet metadata.

mod cache;
mod layout;
mod snapshot;
use cache::Key;
pub use cache::RangeCache;
use layout::Layout;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion_datasource_parquet::metadata::CachedParquetMetaData;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use futures::stream::{BoxStream, StreamExt};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, UploadPart,
    path::Path,
};

use tracing::Span;
use tracing_futures::Instrument;

const NO_INFO: &str = "NO INFO AVAILABLE";

/// An object store that emits one `parquet.request` span per operation.
///
/// Use [`Self::with_range_cache`] with the session's [`RangeCache`] to annotate
/// reads using observed and persisted layouts. [`Self::new`] uses the decoded
/// metadata currently held by DataFusion. Both use the original object requests.
#[derive(Debug, Clone)]
pub struct ParquetTracingStore {
    inner: Arc<dyn ObjectStore>,
    metadata: MetadataSource,
}

#[derive(Debug, Clone)]
enum MetadataSource {
    Session(Arc<FileMetadataCache>),
    Ranges {
        cache: Arc<RangeCache>,
        store: String,
    },
}

impl ParquetTracingStore {
    /// Use the session's current decoded metadata to annotate requests.
    pub fn new(inner: Arc<dyn ObjectStore>, cache: Arc<FileMetadataCache>) -> Self {
        Self {
            inner,
            metadata: MetadataSource::Session(cache),
        }
    }

    /// Use the range cache installed via [`RangeCache::observe_puts`].
    /// `store` identifies the store root, including the bucket for cloud stores.
    pub fn with_range_cache(
        inner: Arc<dyn ObjectStore>,
        cache: Arc<RangeCache>,
        store: String,
    ) -> Self {
        Self {
            inner,
            metadata: MetadataSource::Ranges { cache, store },
        }
    }

    fn range_cache(&self, location: &Path) -> Option<(&RangeCache, Key)> {
        match &self.metadata {
            MetadataSource::Ranges { cache, store } => Some((
                cache,
                Key {
                    store: store.clone(),
                    path: location.as_ref().to_owned(),
                },
            )),
            MetadataSource::Session(_) => None,
        }
    }

    fn observe(&self, meta: &ObjectMeta) {
        if let Some((cache, key)) = self.range_cache(&meta.location) {
            cache.observe(key, meta);
        }
    }

    fn invalidate(&self, location: &Path) {
        if let Some((cache, key)) = self.range_cache(location) {
            cache.invalidate(&key);
        }
    }

    fn layout(&self, path: &Path, current: Option<&ObjectMeta>) -> Option<Layout> {
        if let Some((cache, key)) = self.range_cache(path) {
            return cache.lookup(&key);
        }
        let MetadataSource::Session(cache) = &self.metadata else {
            return None;
        };
        let entry = cache.get(path)?;
        if current.is_some_and(|meta| {
            !entry.is_valid_for(meta)
                || entry.meta.e_tag != meta.e_tag
                || entry.meta.version != meta.version
        }) {
            return None;
        }
        let md = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()?;
        let mut layout = Layout {
            size: entry.meta.size,
            ..Default::default()
        };
        layout.set_regions(md.parquet_metadata());
        Some(layout)
    }
}

impl fmt::Display for ParquetTracingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

fn request(operation: &'static str, location: Option<&Path>, info: Option<&str>) -> Span {
    tracing::info_span!(
        "parquet.request",
        operation,
        object_store.location = location.map(Path::as_ref),
        parquet_info = info
    )
}

#[async_trait]
impl ObjectStore for ParquetTracingStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let span = request("get_opts", Some(location), None);
        let head = options.head;
        let result = self
            .inner
            .get_opts(location, options)
            .instrument(span.clone())
            .await;
        if let Ok(r) = &result {
            self.observe(&r.meta);
        }
        if !span.is_disabled() {
            let info = result.as_ref().ok().filter(|_| !head).and_then(|r| {
                let layout = self.layout(location, Some(&r.meta)).or_else(|| {
                    location
                        .extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
                        .then(|| Layout {
                            size: r.meta.size,
                            ..Default::default()
                        })
                })?;
                layout.describe(std::slice::from_ref(&r.range))
            });
            span.record("parquet_info", info.as_deref().unwrap_or(NO_INFO));
        }
        result
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let span = request("get_ranges", Some(location), None);
        let result = self
            .inner
            .get_ranges(location, ranges)
            .instrument(span.clone())
            .await;
        let footer = result
            .as_ref()
            .ok()
            .and_then(|buffers| layout::metadata_range(ranges, buffers));
        if let Some(footer) = &footer
            && let Some((cache, key)) = self.range_cache(location)
        {
            cache.trailer(key, footer.clone());
        }
        if !span.is_disabled() {
            let info = result.as_ref().ok().and_then(|_| {
                let layout = self.layout(location, None).or_else(|| {
                    footer.map(|r| Layout {
                        size: r.end + parquet::file::FOOTER_SIZE as u64,
                        metadata_start: Some(r.start),
                        regions: None,
                    })
                })?;
                layout.describe(ranges)
            });
            span.record("parquet_info", info.as_deref().unwrap_or(NO_INFO));
        }
        result
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner
            .put_opts(location, payload, opts)
            .instrument(request("put_opts", Some(location), Some(NO_INFO)))
            .await
            .inspect(|_| self.invalidate(location))
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self
            .inner
            .put_multipart_opts(location, opts)
            .instrument(request("put_multipart_opts", Some(location), Some(NO_INFO)))
            .await?;
        Ok(Box::new(TracingUpload {
            inner: upload,
            store: self.clone(),
            location: location.clone(),
        }))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let span = request("delete_stream", None, Some(NO_INFO));
        let store = self.clone();
        span.in_scope(|| self.inner.delete_stream(locations))
            .inspect(move |item| {
                if let Ok(path) = item {
                    store.invalidate(path);
                }
            })
            .instrument(span)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let span = request("list", prefix, Some(NO_INFO));
        let store = self.clone();
        span.in_scope(|| self.inner.list(prefix))
            .inspect(move |item| {
                if let Ok(meta) = item {
                    store.observe(meta);
                }
            })
            .instrument(span)
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let span = request("list_with_offset", prefix, Some(NO_INFO));
        let store = self.clone();
        span.in_scope(|| self.inner.list_with_offset(prefix, offset))
            .inspect(move |item| {
                if let Ok(meta) = item {
                    store.observe(meta);
                }
            })
            .instrument(span)
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let result = self
            .inner
            .list_with_delimiter(prefix)
            .instrument(request("list_with_delimiter", prefix, Some(NO_INFO)))
            .await?;
        for meta in &result.objects {
            self.observe(meta);
        }
        Ok(result)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.inner
            .copy_opts(from, to, opts)
            .instrument(request("copy_opts", Some(from), Some(NO_INFO)))
            .await
            .inspect(|_| self.invalidate(to))
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> Result<()> {
        self.inner
            .rename_opts(from, to, opts)
            .instrument(request("rename_opts", Some(from), Some(NO_INFO)))
            .await
            .inspect(|_| {
                self.invalidate(from);
                self.invalidate(to);
            })
    }
}

/// A multipart upload whose operations emit object-store request spans.
#[derive(Debug)]
struct TracingUpload {
    inner: Box<dyn MultipartUpload>,
    store: ParquetTracingStore,
    location: Path,
}

#[async_trait]
impl MultipartUpload for TracingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let span = request("put_part", Some(&self.location), Some(NO_INFO));
        Box::pin(span.in_scope(|| self.inner.put_part(data)).instrument(span))
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.inner
            .complete()
            .instrument(request("complete", Some(&self.location), Some(NO_INFO)))
            .await
            .inspect(|_| self.store.invalidate(&self.location))
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner
            .abort()
            .instrument(request("abort", Some(&self.location), Some(NO_INFO)))
            .await
    }
}
