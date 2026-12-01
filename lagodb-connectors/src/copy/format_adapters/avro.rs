//! Direct Datum/slot adapters for Avro COPY FROM and COPY TO.

use std::io::BufReader;

use lagodb_core::copy::{
    CopyColumnLayout, CopyDatumCoercion, CopyDatumSource, CopyError, CopyInputRow,
    CopyOutputRow, CopyRowOutcome, CopyTupleDestination,
};

use crate::error::ConnectorError;
use crate::format::avro::{
    AvroDatumRow, AvroObjectHeader, AvroObjectReader, AvroObjectWriter,
    AvroReadColumn, AvroWriteBinding,
};
use crate::format::{AvroWriteCompression, EmptyOutputPolicy, FormatKind};
use crate::storage::{
    InputFile, ProgressReader, ReadProgress, ResolvedStorageLocation, StorageOutput,
};

use super::{FormatCopyDestination, FormatCopyOutput};

struct CopyReadColumn {
    reader: AvroReadColumn,
    coercion: CopyDatumCoercion,
}

/// Avro-to-Datum source for PostgreSQL COPY FROM.
pub(in crate::copy) struct AvroCopySource {
    reader: AvroObjectReader<BufReader<ProgressReader<InputFile>>>,
    columns: Box<[CopyReadColumn]>,
    logical_row: u64,
    progress: ReadProgress,
}

impl AvroCopySource {
    /// The caller has validated that `location` names one exact object.
    pub(in crate::copy) fn open(
        location: &ResolvedStorageLocation,
        layout: &CopyColumnLayout,
    ) -> Result<Self, CopyError> {
        let mut files = FormatKind::Avro.input(location)?.open();
        let first = files.next().expect(
            "Avro COPY FROM resolves one exact object before opening its source",
        );
        let progress = ReadProgress::default();
        let object = ProgressReader::new(first?, Some(progress.clone()));
        let header = AvroObjectHeader::read(BufReader::new(object))?;
        let record = header.record()?;
        let mut columns = Vec::with_capacity(layout.len());
        for column in layout.columns() {
            let name = column.name().to_str().map_err(|_| {
                ConnectorError::invalid_object_schema(
                    FormatKind::Avro,
                    "COPY column names must be valid UTF-8 for Avro",
                )
            })?;
            let source = record
                .fields
                .iter()
                .position(|field| field.name == name)
                .ok_or_else(|| {
                    ConnectorError::invalid_object_schema(
                        FormatKind::Avro,
                        format!("COPY target column {name:?} is missing from the Avro schema"),
                    )
                })?;
            // Decode according to the writer schema, then let PostgreSQL
            // assign the result to the target typmod. COPY does not require
            // numeric precision/scale to match as a foreign scan does.
            let reader = AvroReadColumn::bind(
                source,
                &record.fields[source].schema,
                column.type_oid(),
                -1,
            )?;
            let coercion = CopyDatumCoercion::bind(
                column.type_oid(),
                reader.datum_typmod(),
                column.type_mod(),
            );
            columns.push(CopyReadColumn { reader, coercion });
        }
        let reader = AvroObjectReader::new(
            header,
            columns.iter().map(|column| column.reader.source()),
        )?;
        Ok(Self {
            reader,
            columns: columns.into_boxed_slice(),
            logical_row: 0,
            progress,
        })
    }
}

impl CopyDatumSource for AvroCopySource {
    fn next_row(
        &mut self,
        row: CopyInputRow<'_>,
    ) -> Result<CopyRowOutcome, CopyError> {
        let Some(record) = self.reader.next_row()? else {
            return Ok(CopyRowOutcome::End);
        };
        self.logical_row += 1;
        for (column_index, (target, column)) in
            row.columns().zip(self.columns.iter_mut()).enumerate()
        {
            // SAFETY: COPY selected its per-tuple context for the produced
            // datum, and the reader's binding bound every column's source
            // field.
            let value = match unsafe { column.reader.datum(&record) } {
                Ok(value) => value,
                Err(error) => {
                    return error
                        .into_copy_row_rejection(
                            Some(column_index),
                            format!("Avro record {}", self.logical_row),
                        )
                        .map(CopyRowOutcome::Rejected);
                }
            };
            // PostgreSQL typmod coercion errors unwind to the COPY boundary.
            target.set(unsafe { column.coercion.apply(value) });
        }
        Ok(CopyRowOutcome::Row)
    }

    fn bytes_consumed(&self) -> u64 {
        self.progress.bytes()
    }
}

struct ReadyAvroCopyDestination {
    row: AvroDatumRow,
    writer: AvroObjectWriter,
}

/// Tuple-slot-to-Avro destination for PostgreSQL COPY TO.
pub(super) struct AvroCopyDestination {
    output: Option<StorageOutput>,
    compression: AvroWriteCompression,
    ready: Option<ReadyAvroCopyDestination>,
}

impl AvroCopyDestination {
    pub(super) fn new(
        output: StorageOutput,
        compression: AvroWriteCompression,
    ) -> Self {
        Self {
            output: Some(output),
            compression,
            ready: None,
        }
    }
}

impl CopyTupleDestination for AvroCopyDestination {
    fn initialize(&mut self, layout: &CopyColumnLayout) -> Result<(), CopyError> {
        let fields =
            layout.columns().iter().map(|column| {
                column.name().to_str().map(|name| {
                (name, column.type_oid(), column.type_mod())
            }).map_err(|_| {
                ConnectorError::invalid_object_schema(
                    FormatKind::Avro,
                    "COPY TO output column names must be valid UTF-8 for Avro",
                )
            })
            });
        let binding = AvroWriteBinding::from_copy_columns(fields, layout.len())
            .map_err(CopyError::from)?;
        let output = self
            .output
            .take()
            .expect("COPY TO initializes its destination exactly once");
        self.ready = Some(ReadyAvroCopyDestination {
            row: AvroDatumRow::new(layout.len()),
            writer: AvroObjectWriter::new(output, binding, self.compression)?,
        });
        Ok(())
    }

    fn write_slot(&mut self, row: CopyOutputRow<'_>) -> Result<(), CopyError> {
        let ready = self
            .ready
            .as_mut()
            .expect("COPY TO initializes its destination before producing rows");
        for (index, datum) in row.datums().enumerate() {
            unsafe { ready.row.set_at_bound(index, datum.value()) };
        }
        ready.writer.write_row(&ready.row).map_err(CopyError::from)
    }

    fn bytes_produced(&self) -> u64 {
        self.ready
            .as_ref()
            .map_or(0, |ready| ready.writer.bytes_written())
    }

    fn finish(&mut self) -> Result<(), CopyError> {
        self.ready
            .as_mut()
            .expect("COPY TO initializes its destination before completion")
            .writer
            .finish(EmptyOutputPolicy::EmitFile)
            .map_err(CopyError::from)
    }

    fn abort(&mut self) {
        self.ready = None;
        self.output = None;
    }
}

impl FormatCopyDestination for AvroCopyDestination {
    fn output(&mut self) -> FormatCopyOutput<'_> {
        FormatCopyOutput::Tuples(self)
    }
}
