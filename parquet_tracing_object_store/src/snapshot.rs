//! The first row for an object describes the footer, followed by its column regions.

use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array,
};
use chrono::DateTime;
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::errors::{ParquetError, Result};
use tempfile::NamedTempFile;

use crate::cache::{Entries, Entry, Key};
use crate::layout::{KINDS, Layout, Region};

fn column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    nullable: bool,
) -> Result<&'a T> {
    let array = batch
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref::<T>())
        .ok_or_else(|| {
            ParquetError::General(format!("missing or invalid range-cache column {name}"))
        })?;
    if !nullable && array.null_count() > 0 {
        return Err(ParquetError::General(format!(
            "unexpected null in range-cache column {name}"
        )));
    }
    Ok(array)
}

pub(crate) fn read(path: &Path, capacity: usize) -> Result<Entries> {
    let mut entries = Entries {
        files: Default::default(),
        capacity,
    };
    let file = match File::open(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(entries),
        result => result?,
    };
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut current: Option<(Key, Entry)> = None;
    let mut regions = Vec::new();
    let finish =
        |entries: &mut Entries, current: Option<(Key, Entry)>, regions: &mut Vec<Region>| {
            if let Some((key, mut entry)) = current {
                if entry.layout.regions.is_some() {
                    entry.layout.regions = Some(std::mem::take(regions).into());
                }
                entries.insert(key, entry);
            }
        };
    for batch in reader {
        let batch = batch?;
        let stores = column::<StringArray>(&batch, "store", false)?;
        let paths = column::<StringArray>(&batch, "path", false)?;
        let modified = column::<TimestampNanosecondArray>(&batch, "last_modified", true)?;
        let etags = column::<StringArray>(&batch, "e_tag", true)?;
        let versions = column::<StringArray>(&batch, "version", true)?;
        let used = column::<UInt64Array>(&batch, "last_used_ns", false)?;
        let updated = column::<UInt64Array>(&batch, "updated_ns", false)?;
        let kinds = column::<StringArray>(&batch, "kind", false)?;
        let starts = column::<UInt64Array>(&batch, "start", false)?;
        let ends = column::<UInt64Array>(&batch, "end", false)?;
        let groups = column::<UInt64Array>(&batch, "row_group", false)?;
        let columns = column::<StringArray>(&batch, "column", false)?;
        for i in 0..batch.num_rows() {
            let kind = kinds.value(i);
            let start = starts.value(i);
            let end = ends.value(i);
            if kind == "file" || kind == "decoded file" {
                finish(&mut entries, current.take(), &mut regions);
                if start > end {
                    return Err(ParquetError::General("invalid cached footer".into()));
                }
                let key = Key {
                    store: stores.value(i).to_owned(),
                    path: paths.value(i).to_owned(),
                };
                let entry = Entry {
                    last_modified: modified
                        .is_valid(i)
                        .then(|| DateTime::from_timestamp_nanos(modified.value(i))),
                    e_tag: etags.is_valid(i).then(|| etags.value(i).to_owned()),
                    version: versions.is_valid(i).then(|| versions.value(i).to_owned()),
                    used: used.value(i),
                    updated: updated.value(i),
                    dirty: false,
                    seen: false,
                    layout: Layout {
                        size: end,
                        metadata_start: (start < end).then_some(start),
                        regions: (kind == "decoded file").then(Arc::default),
                    },
                };
                current = Some((key, entry));
            } else {
                let kind = KINDS
                    .iter()
                    .position(|&k| k == kind)
                    .ok_or_else(|| ParquetError::General("invalid cached region kind".into()))?;
                if !current.as_ref().is_some_and(|(_, e)| {
                    e.layout.regions.is_some() && start < end && end <= e.layout.size
                }) {
                    return Err(ParquetError::General("invalid cached region".into()));
                }
                regions.push(Region {
                    range: start..end,
                    kind,
                    group: usize::try_from(groups.value(i))?,
                    column: columns.value(i).into(),
                });
            }
        }
    }
    finish(&mut entries, current, &mut regions);
    Ok(entries)
}

fn batch(key: &Key, entry: &Entry, regions: &[Region], header: bool) -> Result<RecordBatch> {
    let layout = &entry.layout;
    let mut kind = Vec::new();
    let mut start = Vec::new();
    let mut end = Vec::new();
    let mut group = Vec::new();
    let mut column = Vec::new();
    if header {
        kind.push(if layout.regions.is_some() {
            "decoded file"
        } else {
            "file"
        });
        start.push(layout.metadata_start.unwrap_or(layout.size));
        end.push(layout.size);
        group.push(0);
        column.push("");
    }
    for r in regions {
        kind.push(KINDS[r.kind]);
        start.push(r.range.start);
        end.push(r.range.end);
        group.push(r.group as u64);
        column.push(&*r.column);
    }
    let n = kind.len();
    let strings = |value: &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(std::iter::repeat_n(value, n)))
    };
    let modified = entry
        .last_modified
        .map(|time| {
            time.timestamp_nanos_opt().ok_or_else(|| {
                ParquetError::General("last_modified exceeds nanosecond timestamp range".into())
            })
        })
        .transpose()?;
    let modified = TimestampNanosecondArray::from(vec![modified; n]).with_timezone("UTC");
    let optional_strings = |value: Option<&str>| -> ArrayRef {
        Arc::new(StringArray::from_iter(std::iter::repeat_n(value, n)))
    };
    Ok(RecordBatch::try_from_iter_with_nullable([
        ("store", strings(&key.store), false),
        ("path", strings(&key.path), false),
        ("last_modified", Arc::new(modified), true),
        ("e_tag", optional_strings(entry.e_tag.as_deref()), true),
        ("version", optional_strings(entry.version.as_deref()), true),
        (
            "last_used_ns",
            Arc::new(UInt64Array::from(vec![entry.used; n])),
            false,
        ),
        ("kind", Arc::new(StringArray::from(kind)), false),
        ("start", Arc::new(UInt64Array::from(start)), false),
        ("end", Arc::new(UInt64Array::from(end)), false),
        ("row_group", Arc::new(UInt64Array::from(group)), false),
        ("column", Arc::new(StringArray::from(column)), false),
        (
            "updated_ns",
            Arc::new(UInt64Array::from(vec![entry.updated; n])),
            false,
        ),
    ])?)
}

pub(crate) fn save(path: &Path, local: &Entries) -> Result<()> {
    if !local.files.values().any(|entry| entry.dirty) {
        return Ok(());
    }
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.with_added_extension("lock"))?;
    lock.lock()?;
    let mut merged = read(path, local.capacity)?;
    for (key, entry) in &local.files {
        if !entry.dirty {
            continue;
        }
        if let Some(old) = merged.files.get_mut(key) {
            let used = old.used.max(entry.used);
            if entry.updated > old.updated {
                let mut replacement = entry.clone();
                if entry.last_modified == old.last_modified
                    && entry.e_tag == old.e_tag
                    && entry.version == old.version
                    && entry.layout.size == old.layout.size
                    && entry.layout.metadata_start == old.layout.metadata_start
                    && replacement.layout.regions.is_none()
                {
                    replacement.layout.regions.clone_from(&old.layout.regions);
                }
                *old = replacement;
            }
            old.used = used;
        } else {
            merged.insert(key.clone(), entry.clone());
        }
    }
    let mut tmp = NamedTempFile::new_in(dir)?;
    let Some((key, entry)) = merged.files.iter().next() else {
        return Ok(());
    };
    let schema = batch(key, entry, &[], true)?.schema();
    let mut writer = ArrowWriter::try_new(tmp.as_file_mut(), schema, None)?;
    for (key, entry) in &merged.files {
        writer.write(&batch(key, entry, &[], true)?)?;
        for chunk in entry
            .layout
            .regions
            .as_deref()
            .unwrap_or_default()
            .chunks(4096)
        {
            writer.write(&batch(key, entry, chunk, false)?)?;
        }
    }
    writer.close()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}
