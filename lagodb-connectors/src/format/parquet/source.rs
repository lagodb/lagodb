//! Synchronous file-set reader shared by scans, sampling, COPY FROM and
//! query offload.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Fields, Schema};
use lagodb_arrow::BoundBatch;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::PageIndexPolicy;

use crate::error::ConnectorError;
use crate::format::FormatKind;
use crate::storage::{InputFile, InputFiles, ReadProgress};

use super::ParquetBoundPredicate;
use super::file_runner::{ParquetFileRunner, ParquetScanFilterOptions};
use super::read_binding::ParquetReadBinding;
use super::reader::ParquetObjectReader;

const PARQUET_BATCH_SIZE: usize = 8_192;

/// One file to read, optionally restricted to the row groups it owns.
pub(crate) struct ParquetSplit {
    pub(crate) file: InputFile,
    /// A byte range owning each row group whose midpoint it contains, as
    /// parquet-mr and iceberg-lite assign split row groups.
    pub(crate) range: Option<Range<u64>>,
    /// Predicates replacing the current ones from this split on.
    pub(crate) replace_filters: Option<Box<[ParquetBoundPredicate]>>,
}

impl ParquetSplit {
    pub(crate) const fn whole(file: InputFile) -> Self {
        Self {
            file,
            range: None,
            replace_filters: None,
        }
    }
}

/// Ordered splits read by one [`ParquetBatchSource`].
pub(crate) trait ParquetSplits {
    type Error: From<ConnectorError>;

    fn next_split(&mut self) -> Option<Result<ParquetSplit, Self::Error>>;
}

impl ParquetSplits for InputFiles {
    type Error = ConnectorError;

    fn next_split(&mut self) -> Option<Result<ParquetSplit, ConnectorError>> {
        self.next().map(|file| file.map(ParquetSplit::whole))
    }
}

/// Schema-bound conversion of projected Parquet batches.
pub(crate) trait ParquetBatchBinding {
    type Batch;

    /// Root columns the reader projects, ascending.
    fn roots(&self) -> &[usize];

    /// # Safety
    ///
    /// `batch` comes from this binding's root projection of a file whose
    /// root fields equal those of the schema the binding was built from.
    unsafe fn bind_batch(
        &self,
        batch: RecordBatch,
    ) -> Result<Self::Batch, ConnectorError>;
}

impl ParquetBatchBinding for ParquetReadBinding {
    type Batch = BoundBatch;

    fn roots(&self) -> &[usize] {
        ParquetReadBinding::roots(self)
    }

    unsafe fn bind_batch(
        &self,
        batch: RecordBatch,
    ) -> Result<BoundBatch, ConnectorError> {
        Ok(unsafe { ParquetReadBinding::bind_batch(self, batch) })
    }
}

struct SourceBinding<B> {
    schema: Arc<Schema>,
    binding: B,
}

pub(crate) struct ParquetBatchSource<S = InputFiles, B = ParquetReadBinding> {
    splits: S,
    binding: Option<SourceBinding<B>>,
    runner: Option<ParquetFileRunner>,
    filters: Box<[ParquetBoundPredicate]>,
    filter_options: ParquetScanFilterOptions,
    batch_size: usize,
    completed_bytes: u64,
    progress: Option<ReadProgress>,
}

impl<S: ParquetSplits, B: ParquetBatchBinding> ParquetBatchSource<S, B> {
    pub(crate) fn open(
        splits: S,
        filters: Box<[ParquetBoundPredicate]>,
        bind: impl FnOnce(&Schema) -> Result<B, ConnectorError>,
    ) -> Result<Self, S::Error> {
        Self::open_with_options(
            splits,
            filters,
            PARQUET_BATCH_SIZE,
            ParquetScanFilterOptions::default(),
            bind,
        )
    }

    /// Bind from the first split's schema. Every later split must have the
    /// same root fields; batches are not checked again.
    pub(crate) fn open_with_options(
        splits: S,
        filters: Box<[ParquetBoundPredicate]>,
        batch_size: usize,
        filter_options: ParquetScanFilterOptions,
        bind: impl FnOnce(&Schema) -> Result<B, ConnectorError>,
    ) -> Result<Self, S::Error> {
        let mut source = Self {
            splits,
            binding: None,
            runner: None,
            filters,
            filter_options,
            batch_size,
            completed_bytes: 0,
            progress: None,
        };
        let Some(first) = source.splits.next_split() else {
            return Ok(source);
        };
        let (object, metadata, range) = source.begin_split(first?)?;
        let schema = Arc::clone(metadata.schema());
        let binding = bind(&schema)?;
        source.runner = ParquetFileRunner::try_new(
            object,
            metadata,
            &source.filters,
            binding.roots(),
            range,
            &source.filter_options,
            source.batch_size,
        )?;
        source.binding = Some(SourceBinding { schema, binding });
        Ok(source)
    }

    /// Adopt the split's predicates and open its footer once.
    fn begin_split(
        &mut self,
        split: ParquetSplit,
    ) -> Result<
        (ParquetObjectReader, ArrowReaderMetadata, Option<Range<u64>>),
        ConnectorError,
    > {
        let ParquetSplit {
            file,
            range,
            replace_filters,
        } = split;
        if let Some(filters) = replace_filters {
            self.filters = filters;
        }
        let (object, progress) = ParquetObjectReader::with_progress(file);
        self.progress = Some(progress);
        let mut arrow_options = ArrowReaderOptions::new();
        if self.filter_options.has_external_row_filters()
            || (self.filter_options.row_filter_enabled() && !self.filters.is_empty())
        {
            arrow_options =
                arrow_options.with_offset_index_policy(PageIndexPolicy::Optional);
        }
        let mut metadata = object.load_metadata(arrow_options)?;
        if self.filter_options.string_views_enabled() {
            metadata = Self::with_string_views(metadata)?;
        }
        Ok((object, metadata, range))
    }

    /// Decode the top-level string columns of a file as `Utf8View`.
    fn with_string_views(
        metadata: ArrowReaderMetadata,
    ) -> Result<ArrowReaderMetadata, ConnectorError> {
        let schema = metadata.schema();
        let fields = schema
            .fields()
            .iter()
            .map(|field| match field.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => {
                    let field = field.as_ref().clone();
                    Arc::new(field.with_data_type(DataType::Utf8View))
                }
                _ => Arc::clone(field),
            })
            .collect::<Fields>();
        if fields == *schema.fields() {
            return Ok(metadata);
        }
        let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
        let options = ArrowReaderOptions::new().with_schema(Arc::new(schema));
        Ok(ArrowReaderMetadata::try_new(
            Arc::clone(metadata.metadata()),
            options,
        )?)
    }

    fn open_next_reader(&mut self) -> Result<bool, S::Error> {
        let Some(split) = self.splits.next_split() else {
            return Ok(false);
        };
        let (object, metadata, range) = self.begin_split(split?)?;
        let binding = self
            .binding
            .as_ref()
            .expect("non-empty input has a bound schema");
        if metadata.schema().fields() != binding.schema.fields() {
            return Err(ConnectorError::invalid_object_schema(
                FormatKind::Parquet,
                "objects under one prefix do not share the same Arrow schema",
            )
            .into());
        }
        self.runner = ParquetFileRunner::try_new(
            object,
            metadata,
            &self.filters,
            binding.binding.roots(),
            range,
            &self.filter_options,
            self.batch_size,
        )?;
        Ok(true)
    }

    pub(crate) fn next_batch(&mut self) -> Result<Option<B::Batch>, S::Error> {
        loop {
            if let Some(runner) = self.runner.as_mut()
                && let Some(batch) = runner.next_batch()?
            {
                if batch.num_rows() == 0 {
                    continue;
                }
                let binding = self.binding.as_ref().expect("a reader has a binding");
                // SAFETY: every split's root fields are checked at open; the
                // runner yields batches projected to `binding.roots()` with
                // logical Arrow types restored.
                return Ok(Some(unsafe { binding.binding.bind_batch(batch) }?));
            }
            self.close_reader();
            if !self.open_next_reader()? {
                return Ok(None);
            }
        }
    }

    pub(crate) fn close_reader(&mut self) {
        self.runner = None;
        if let Some(progress) = self.progress.take() {
            self.completed_bytes =
                self.completed_bytes.saturating_add(progress.bytes());
        }
    }

    pub(crate) fn bytes_consumed(&self) -> u64 {
        self.completed_bytes
            .saturating_add(self.progress.as_ref().map_or(0, ReadProgress::bytes))
    }
}

impl<B: ParquetBatchBinding> ParquetBatchSource<InputFiles, B> {
    pub(crate) fn reset(&mut self, filters: Option<Box<[ParquetBoundPredicate]>>) {
        self.close_reader();
        self.completed_bytes = 0;
        self.splits.reset();
        if let Some(filters) = filters {
            self.filters = filters;
        }
    }
}
