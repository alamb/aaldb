//! API for mapping byte ranges to regions of a Parquet file

use std::collections::HashMap;
use std::fmt::{self, Display, Write};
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

/// A comma-separated list showing at most the first and last five items.
struct TraceList<'a, T>(&'a [T]);

impl<T: Display> Display for TraceList<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const EDGE: usize = 5;
        let items = self.0;
        let abbreviated = items.len() > 2 * EDGE;
        let head = if abbreviated { &items[..EDGE] } else { items };
        for (i, item) in head.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{item}")?;
        }
        if abbreviated {
            f.write_str(", ...")?;
            for item in &items[items.len() - EDGE..] {
                write!(f, ", {item}")?;
            }
        }
        Ok(())
    }
}

/// A decimal byte size with up to two fractional digits.
struct ByteSize(u64);

impl Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bytes = self.0;
        let (scale, unit) = match bytes {
            0..1_000 => return write!(f, "{bytes}B"),
            1_000..1_000_000 => (1_000, "KB"),
            1_000_000..1_000_000_000 => (1_000_000, "MB"),
            _ => (1_000_000_000, "GB"),
        };
        let hundredths = (bytes / scale) * 100 + ((bytes % scale) * 100 + scale / 2) / scale;
        let whole = hundredths / 100;
        let fraction = hundredths % 100;
        match fraction {
            0 => write!(f, "{whole}{unit}"),
            n if n.is_multiple_of(10) => write!(f, "{whole}.{}{unit}", n / 10),
            n => write!(f, "{whole}.{n:02}{unit}"),
        }
    }
}

/// Coverage of a region kind for row groups with identical column selections.
#[derive(Default)]
struct Coverage {
    groups: Vec<usize>,
    bytes: u64,
}

/// One trace label for a Parquet region kind and its covered columns and row groups.
struct RegionLabel<'a> {
    kind: usize,
    columns: Vec<&'a str>,
    coverage: Coverage,
}

impl Display for RegionLabel<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let groups = &self.coverage.groups;
        let column = if self.columns.len() == 1 {
            "column"
        } else {
            "columns"
        };
        let row_group = if groups.len() == 1 {
            "Row Group"
        } else {
            "Row Groups"
        };
        write!(
            f,
            "{} {} for {} {column}: {}, {} {row_group}: {}",
            ByteSize(self.coverage.bytes),
            KINDS[self.kind],
            self.columns.len(),
            TraceList(&self.columns),
            groups.len(),
            TraceList(groups)
        )
    }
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
        let bytes_read = |region: &Range<u64>| -> u64 {
            let i = reads.partition_point(|read| read.end <= region.start);
            reads[i..]
                .iter()
                .take_while(|read| read.start < region.end)
                .map(|read| {
                    read.end
                        .min(region.end)
                        .saturating_sub(read.start.max(region.start))
                })
                .sum()
        };
        let mut description = String::new();
        if let Some(trailer) = self.size.checked_sub(FOOTER_SIZE as u64)
            && bytes_read(&(self.metadata_start.unwrap_or(trailer)..self.size)) > 0
        {
            description.push_str("Metadata Footer");
        }
        let mut groups_by_columns = HashMap::new();
        for group in self
            .regions
            .as_deref()
            .unwrap_or_default()
            .chunk_by(|a, b| a.group == b.group && a.kind == b.kind)
        {
            let mut names = Vec::new();
            let mut bytes = 0;
            for region in group {
                let count = bytes_read(&region.range);
                if count > 0 {
                    names.push(region.column.as_ref());
                    bytes += count;
                }
            }
            if !names.is_empty() {
                let coverage = groups_by_columns
                    .entry((group[0].kind, names))
                    .or_insert_with(Coverage::default);
                coverage.groups.push(group[0].group);
                coverage.bytes += bytes;
            }
        }
        // Keep labels in the order the reader encounters them in the layout.
        let mut labels: Vec<_> = groups_by_columns
            .into_iter()
            .map(|((kind, columns), coverage)| RegionLabel {
                kind,
                columns,
                coverage,
            })
            .collect();
        labels.sort_unstable_by_key(|label| (label.coverage.groups[0], label.kind));
        for label in labels {
            if !description.is_empty() {
                description.push_str("; ");
            }
            write!(description, "{label}").expect("writing to a String cannot fail");
        }
        (!description.is_empty()).then_some(description)
    }
}
