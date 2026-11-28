# lagodb-arrow

[![Rust](https://img.shields.io/badge/rust-1.99.1%2B-blue.svg)](https://www.rust-lang.org)
[![PostgreSQL](https://img.shields.io/badge/postgresql-15%20%7C%2016%20%7C%2017%20%7C%2018-blue.svg)](https://www.postgresql.org)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](../LICENSE)

**PostgreSQL⇆Arrow interoperability for LagoDB runtimes and providers.**

`lagodb-arrow` owns the shared Arrow boundary: format-neutral directional
conversion bindings between Arrow arrays and PostgreSQL datums/slots, plus the
typed provider adapter that exports serial and parallel-worker scans through the
Arrow C Stream ABI. It contains no query-engine execution logic and never names
a table or file format.

The crate is a library (`rlib`) linked into the extension crates that need it:

- [lagodb-iceberg](../lagodb-iceberg) binds Iceberg managed/foreign storage
  representations and implements the typed table-scan provider SPI.
- [lagodb-connectors](../lagodb-connectors) binds canonical Parquet FDW and
  `COPY` read/write bindings.
- [lagodb-query](../lagodb-query) binds query output representations and scalar
  array readers/builders for PostgreSQL expression evaluation.

## Principle: directional bindings, explicit representations, shared primitives

Read and write bindings are separated by direction while reusing stateless
temporal and decimal primitives:

- **`ReadBinding` + `ReadRepresentation`**: Binds an Arrow `FieldRef` and target
  `PgType` under an explicit representation (`Canonical`, `Int32AsInt2`,
  `Int64AsOid`, `IntervalStructI64`, `PgTextInput`, `ValidatedJsonText`,
  `PrevalidatedJsonText`, `TimestampNanosFloor`, `NumericFromFloat64`,
  `NumericFromInt32`), with container constructors (`ReadBinding::list`,
  `ReadBinding::composite`, `ReadBinding::from_jsonb`).
- **`WriteBinding` + `WriteRepresentation`**: Binds a source `PgType` to a full
  Arrow `FieldRef` (`Canonical`, `Int2AsInt32`, `OidAsInt64`,
  `IntervalStructI64`, `PgTextOutput`, `JsonText`,
  `TimestampMicrosAsNanos`), preserving physical `DataType` details (`Binary`
  vs `LargeBinary`, `Utf8` vs `LargeUtf8`, and exact `Timestamp` timezone
  strings).
- **`JsonbReadBinding` / `JsonbWriteBinding`**: Compiles recursive `Struct` /
  `List` / `Map` ↔ `jsonb` conversions once from `FieldRef`, keeping write
  defaults (`JsonbWriteDefault` / `JsonbWriteDefaults`) exclusive to
  `JsonbWriteBinding`.

## Read and write paths

- **Read:** `ReadColumnBinding` compiles a `ReadBinding` once into a single
  decoder-owned tree; `ArrowColumnDecoder::bind_batch_unchecked` binds concrete
  arrays per batch into a flattened `ArrayReader` that materializes `Datum`s
  directly without per-element `Cell` intermediates.
- **Write:** `SlotWriteBuffer` appends relation slot rows (via
  `SlotWriteColumnBinding`) and `DatumWriteBuffer` appends slot-free datum
  streams (such as `COPY TO`) through a flattened `ColumnWriter` slice.
- **Expressions:** `PgDatumArrayReader` and `PgDatumArrayBuilder` bind single
  Arrow arrays to PostgreSQL scalar expression arguments and results.

## Testing

Conversion behavior is covered through the existing PostgreSQL regression and
workspace integration suites in `lagodb-iceberg`, `lagodb-connectors`, and
`lagodb-query`. These exercise live backend round-trips, slot decoding, TOAST
detoasting, representation binding, and conversion error reporting.

## License

This project is licensed under the Apache License 2.0. See [LICENSE](../LICENSE)
for details.
