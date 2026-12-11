//! API for mapping byte ranges to regions of a Parquet file

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::file::FOOTER_SIZE;
use parquet::file::metadata::{ColumnChunkMetaData, FooterTail, ParquetMetaData};

pub(crate) fn reaches_eof(ranges: &[Range<u64>], size: u64) -> bool {
    ranges.iter().any(|r| r.start < size && r.end >= size)
}

/// A cold get_ranges returns bytes without ObjectMeta. Check the end of the
/// rightmost returned data for a Parquet trailer whose metadata fits in the file.
pub(crate) fn metadata_range(ranges: &[Range<u64>], buffers: &[Bytes]) -> Option<Range<u64>> {
    let (range, bytes) = ranges
        .iter()
        .zip(buffers)
        .filter(|(_, bytes)| !bytes.is_empty())
        .max_by_key(|(range, _)| range.end)?;
    if bytes.len() as u64 > range.end.checked_sub(range.start)? {
        return None;
    }
    let (prefix, tail) = bytes.split_last_chunk::<FOOTER_SIZE>()?;
    let footer = FooterTail::try_new(tail).ok()?;
    // The serialized metadata follows the four-byte file header.
    let metadata_end = range.start.checked_add(prefix.len() as u64)?;
    if footer.metadata_length() == 0 || footer.metadata_length() as u64 + 4 > metadata_end {
        return None;
    }
    metadata_end.checked_add(FOOTER_SIZE as u64)?;
    Some(metadata_end - footer.metadata_length() as u64..metadata_end)
}

/// Merge only touching or overlapping requests. The gaps in a multi-range read
/// can contain entire columns that the reader skipped.
fn requested_ranges(ranges: &[Range<u64>], file_size: u64) -> Vec<Range<u64>> {
    let mut ranges: Vec<_> = ranges
        .iter()
        .map(|r| r.start..r.end.min(file_size))
        .filter(|r| !r.is_empty())
        .collect();
    ranges.sort_unstable_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for r in ranges {
        if let Some(last) = merged.last_mut()
            && last.end >= r.start
        {
            last.end = last.end.max(r.end);
        } else {
            merged.push(r);
        }
    }
    merged
}

fn page_ranges(col: &ColumnChunkMetaData) -> Option<(Range<u64>, Range<u64>)> {
    let data = u64::try_from(col.data_page_offset()).ok()?;
    let start = u64::try_from(
        col.dictionary_page_offset()
            .unwrap_or(col.data_page_offset()),
    )
    .ok()?;
    let end = start.checked_add(u64::try_from(col.compressed_size()).ok()?)?;
    (start <= data && data <= end).then_some((start..data, data..end))
}

fn bloom_range(col: &ColumnChunkMetaData) -> Option<Range<u64>> {
    let start = u64::try_from(col.bloom_filter_offset()?).ok()?;
    let size = u64::try_from(col.bloom_filter_length()?).ok()?;
    Some(start..start.checked_add(size)?)
}

pub(crate) const KINDS: [&str; 5] = [
    "BloomFilter",
    "ColumnIndex",
    "OffsetIndex",
    "DictionaryPage",
    "DataPages",
];

/// The byte range occupied by one kind of data for a column in a row group.
#[derive(Debug, Clone)]
pub(crate) struct Region {
    pub range: Range<u64>,
    pub group: usize,
    pub kind: usize,
    pub column: Arc<str>,
}

/// The footer and column ranges known for a file, grouped by row group and kind.
#[derive(Debug, Clone, Default)]
pub(crate) struct Layout {
    pub size: u64,
    pub metadata_start: Option<u64>,
    pub regions: Option<Arc<[Region]>>,
}

impl Layout {
    pub fn set_regions(&mut self, metadata: &ParquetMetaData) {
        let mut regions = Vec::new();
        for (group, row_group) in metadata.row_groups().iter().enumerate() {
            let mut kinds: [Vec<Region>; 5] = Default::default();
            for col in row_group.columns() {
                if col.file_path().is_some_and(|path| !path.is_empty()) {
                    continue;
                }
                let column: Arc<str> = col.column_path().string().into();
                let (dictionary, data) = page_ranges(col).unzip();
                let ranges = [
                    bloom_range(col),
                    col.column_index_range(),
                    col.offset_index_range(),
                    dictionary,
                    data,
                ];
                for (kind, range) in ranges.into_iter().enumerate() {
                    if let Some(range) = range.filter(|r| !r.is_empty() && r.end <= self.size) {
                        kinds[kind].push(Region {
                            range,
                            group,
                            kind,
                            column: column.clone(),
                        });
                    }
                }
            }
            regions.extend(kinds.into_iter().flatten());
        }
        self.regions = Some(regions.into());
    }

    pub fn describe(&self, ranges: &[Range<u64>]) -> Option<String> {
        if reaches_eof(ranges, self.size) {
            return Some("footer fetch".to_owned());
        }
        let reads = requested_ranges(ranges, self.size);
        let overlaps = |region: &Range<u64>| {
            let i = reads.partition_point(|read| read.end <= region.start);
            !region.is_empty() && reads.get(i).is_some_and(|read| read.start < region.end)
        };
        let mut labels = Vec::new();
        if let Some(trailer) = self.size.checked_sub(FOOTER_SIZE as u64)
            && overlaps(&(self.metadata_start.unwrap_or(trailer)..self.size))
        {
            labels.push("Metadata Footer".to_owned());
        }
        for group in self
            .regions
            .as_deref()
            .unwrap_or_default()
            .chunk_by(|a, b| a.group == b.group && a.kind == b.kind)
        {
            let names: Vec<_> = group
                .iter()
                .filter(|r| overlaps(&r.range))
                .map(|r| r.column.as_ref())
                .collect();
            if names.is_empty() {
                continue;
            }
            let kind = KINDS[group[0].kind];
            let column = match (kind, names.len()) {
                ("BloomFilter", 1) => "Column",
                ("BloomFilter", _) => "Columns",
                (_, 1) => "for column",
                _ => "for columns",
            };
            labels.push(format!(
                "{kind} {column} {}, Row Group {}",
                names.join(", "),
                group[0].group
            ));
        }
        (!labels.is_empty()).then(|| labels.join("; "))
    }
}
