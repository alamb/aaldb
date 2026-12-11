use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use datafusion::arrow::array::RecordBatch;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use parquet::arrow::ArrowWriter;
use tempfile::NamedTempFile;

use super::encode;

const FILE_ROWS: usize = 100_000;
const FILE_AGE: Duration = Duration::from_secs(60);

/// An OpenTelemetry span exporter that writes batches to local Parquet files.
#[derive(Clone, Debug)]
pub(super) struct ParquetExporter {
    files: Arc<Mutex<Files>>,
    resource: Resource,
}

impl ParquetExporter {
    pub fn new(dir: PathBuf) -> Self {
        let files = Arc::new(Mutex::new(Files {
            dir,
            prefix: format!(
                "{}-{}",
                Utc::now().format("%Y%m%dT%H%M%S%.9fZ"),
                std::process::id()
            ),
            seq: 0,
            open: None,
            disabled: false,
        }));
        // An idle prompt can have a partially filled file. Wake at its deadline
        // even if the SDK has no more batches to send.
        let weak = Arc::downgrade(&files);
        tokio::spawn(async move {
            let mut delay = FILE_AGE;
            loop {
                tokio::time::sleep(delay).await;
                let Some(files) = weak.upgrade() else { break };
                let Ok(Some(next)) = tokio::task::spawn_blocking(move || {
                    let mut files = files.lock().unwrap();
                    if files.disabled {
                        return None;
                    }
                    let age = files
                        .open
                        .as_ref()
                        .map(|f| f.opened.elapsed())
                        .unwrap_or_default();
                    if age < FILE_AGE {
                        return Some(FILE_AGE - age);
                    }
                    files.operation(Files::publish);
                    Some(FILE_AGE)
                })
                .await
                else {
                    break;
                };
                delay = next;
            }
        });
        Self {
            files,
            resource: Resource::builder_empty().build(),
        }
    }

    pub fn publish(&self) {
        self.files.lock().unwrap().operation(Files::publish);
    }
}

impl SpanExporter for ParquetExporter {
    fn set_resource(&mut self, resource: &Resource) {
        self.resource = resource.clone();
    }

    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        // The SDK invokes this on its batch processor thread.
        self.files
            .lock()
            .unwrap()
            .operation(|files| files.write(encode::batch(&batch, &self.resource)?));
        Ok(())
    }

    fn shutdown_with_timeout(&mut self, _: Duration) -> OTelSdkResult {
        self.publish();
        Ok(())
    }
}

/// The current file and rotation state for one exporter.
#[derive(Debug)]
struct Files {
    dir: PathBuf,
    prefix: String,
    seq: u64,
    open: Option<OpenFile>,
    disabled: bool,
}

/// A trace file being written and the age and row count used to rotate it.
#[derive(Debug)]
struct OpenFile {
    writer: ArrowWriter<NamedTempFile>,
    path: PathBuf,
    opened: Instant,
    rows: usize,
}

impl Files {
    fn operation(&mut self, f: impl FnOnce(&mut Self) -> Result<()>) {
        if !self.disabled
            && let Err(error) = f(self)
        {
            eprintln!(
                "Disabling Parquet tracing in {}: {error:#}",
                self.dir.display()
            );
            self.disabled = true;
            self.open = None;
        }
    }

    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            if self.open.is_none() {
                fs::create_dir_all(&self.dir)?;
                // LocalFileSystem excludes staged uploads ending in #<digits>
                // from listings. Queries only discover files with a complete footer.
                let file = tempfile::Builder::new()
                    .suffix("#1")
                    .tempfile_in(&self.dir)?;
                let path = self
                    .dir
                    .join(format!("{}-{}.parquet", self.prefix, self.seq));
                self.seq += 1;
                self.open = Some(OpenFile {
                    writer: ArrowWriter::try_new(file, batch.schema(), None)?,
                    path,
                    opened: Instant::now(),
                    rows: 0,
                });
            }
            let file = self.open.as_mut().unwrap();
            let count = (batch.num_rows() - offset).min(FILE_ROWS - file.rows);
            file.writer.write(&batch.slice(offset, count))?;
            file.writer.flush()?;
            file.rows += count;
            offset += count;
            if file.rows == FILE_ROWS || file.opened.elapsed() >= FILE_AGE {
                self.publish()?;
            }
        }
        Ok(())
    }

    fn publish(&mut self) -> Result<()> {
        if let Some(file) = self.open.take() {
            let temp = file.writer.into_inner()?;
            temp.persist_noclobber(&file.path)
                .with_context(|| format!("publishing {}", file.path.display()))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::fs::File;

    #[test]
    fn rollover_preserves_rows_and_batch_boundaries() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut files = Files {
            dir: dir.path().into(),
            prefix: "test".into(),
            seq: 0,
            open: None,
            disabled: false,
        };
        let batch = RecordBatch::try_from_iter([(
            "n",
            Arc::new(Int64Array::from_iter_values(0..FILE_ROWS as i64 + 1)) as _,
        )])?;
        files.write(batch.slice(0, FILE_ROWS - 1))?;
        files.write(batch.slice(FILE_ROWS - 1, 2))?;
        assert!(!dir.path().join("test-1.parquet").exists());
        files.publish()?;
        for (name, groups) in [
            ("test-0.parquet", vec![(FILE_ROWS - 1) as i64, 1]),
            ("test-1.parquet", vec![1]),
        ] {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(File::open(dir.path().join(name))?)?;
            assert_eq!(
                reader
                    .metadata()
                    .row_groups()
                    .iter()
                    .map(|g| g.num_rows())
                    .collect::<Vec<_>>(),
                groups
            );
        }
        Ok(())
    }
}
