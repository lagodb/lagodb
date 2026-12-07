//! PostgreSQL `upper` and `lower` under a C `LC_CTYPE`.
//!
//! PostgreSQL maps only the ASCII letters when the collation's character
//! classification is C (`asc_toupper`/`asc_tolower`, formatting.c), and keeps
//! every other byte. DataFusion's `upper` and `lower` apply Unicode case
//! mapping to non-ASCII text. An ASCII byte never occurs inside a multibyte
//! UTF-8 sequence, so mapping a value's bytes keeps it valid UTF-8 of the
//! same length. Only the bytes the array addresses are mapped, as
//! DataFusion's own ASCII case conversion does (`string::common`): the
//! offset range of a sliced array, and the value of each view.
//!
//! `map_offsets` and `map_views` are adapted from DataFusion 56.0.0's
//! `case_conversion_ascii_array` and `case_conversion_utf8view_ascii_inner`
//! (`datafusion-functions`, `src/string/common.rs`), Apache License 2.0,
//! copyright The Apache Software Foundation, which DataFusion keeps private.
//! Compare them with that file when upgrading DataFusion.

use std::mem;
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, GenericStringArray, OffsetSizeTrait, StringViewArray,
};
use arrow_buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, Volatility,
};

/// The bytes of a string view holding its value inline (`ByteView`,
/// arrow-data).
const INLINE_VIEW_BYTES: usize = 12;
/// The first and the largest data buffer the mapped long values of a view
/// array are packed into, as Arrow's `GenericByteViewBuilder` grows them.
const VIEW_INITIAL_BLOCK_BYTES: usize = 8 * 1024;
const VIEW_MAX_BLOCK_BYTES: usize = 2 * 1024 * 1024;

static UPPER: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| PgAsciiCaseUdf::udf(AsciiCase::Upper));
static LOWER: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| PgAsciiCaseUdf::udf(AsciiCase::Lower));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum AsciiCase {
    Upper,
    Lower,
}

impl AsciiCase {
    /// Map `array` with the byte mapping inlined into the loops.
    fn map_array(self, array: &ArrayRef) -> DataFusionResult<ArrayRef> {
        match self {
            Self::Upper => Self::map_with(array, u8::to_ascii_uppercase),
            Self::Lower => Self::map_with(array, u8::to_ascii_lowercase),
        }
    }

    fn map_with<F: Fn(&u8) -> u8>(
        array: &ArrayRef,
        map: F,
    ) -> DataFusionResult<ArrayRef> {
        Ok(match array.data_type() {
            DataType::Utf8 => Self::map_offsets(array.as_string::<i32>(), map),
            DataType::LargeUtf8 => Self::map_offsets(array.as_string::<i64>(), map),
            DataType::Utf8View => Self::map_views(array.as_string_view(), map),
            other => {
                return Err(DataFusionError::Internal(format!(
                    "PostgreSQL ASCII case mapping received {other}"
                )));
            }
        })
    }

    /// The bytes between the first and the last offset, mapped, under
    /// offsets rebased to them.
    fn map_offsets<O: OffsetSizeTrait, F: Fn(&u8) -> u8>(
        array: &GenericStringArray<O>,
        map: F,
    ) -> ArrayRef {
        let offsets = array.offsets();
        let first = offsets[0];
        let last = offsets[offsets.len() - 1];
        let values = array.values()[first.as_usize()..last.as_usize()]
            .iter()
            .map(map)
            .collect::<Buffer>();
        let offsets = if first.as_usize() == 0 {
            offsets.clone()
        } else {
            let rebased = offsets
                .iter()
                .map(|&offset| offset - first)
                .collect::<ScalarBuffer<O>>();
            // SAFETY: subtracting the first of monotonic offsets keeps them
            // monotonic and starting at zero.
            unsafe { OffsetBuffer::new_unchecked(rebased) }
        };
        // SAFETY: the offsets address `values` as they addressed the input's
        // bytes, and the mapping changes ASCII bytes only, so every value is
        // still valid UTF-8.
        Arc::new(unsafe {
            GenericStringArray::<O>::new_unchecked(
                offsets,
                values,
                array.nulls().cloned(),
            )
        })
    }

    /// Each inline value mapped in its view; each long value mapped into
    /// new data buffers, its view rewritten to address it.
    fn map_views<F: Fn(&u8) -> u8>(array: &StringViewArray, map: F) -> ArrayRef {
        let nulls = array.nulls();
        let data = array.data_buffers();
        let mut views = Vec::with_capacity(array.len());
        let mut blocks = Vec::new();
        let mut block: Vec<u8> = Vec::new();
        let mut block_size = VIEW_INITIAL_BLOCK_BYTES;
        for (index, &view) in array.views().iter().enumerate() {
            // A null row reads no bytes, so its view addresses none.
            if nulls.is_some_and(|nulls| nulls.is_null(index)) {
                views.push(0);
                continue;
            }
            let length = view as u32 as usize;
            let mut bytes = view.to_le_bytes();
            if length <= INLINE_VIEW_BYTES {
                for byte in &mut bytes[4..4 + length] {
                    *byte = map(byte);
                }
            } else {
                if block.capacity() - block.len() < length {
                    if !block.is_empty() {
                        blocks.push(Buffer::from_vec(mem::take(&mut block)));
                    }
                    block_size = (block_size * 2).min(VIEW_MAX_BLOCK_BYTES);
                    block.reserve(length.max(block_size));
                }
                let field = |range: Range<usize>| {
                    let mut field = [0; 4];
                    field.copy_from_slice(&bytes[range]);
                    u32::from_le_bytes(field) as usize
                };
                let (buffer, offset) = (field(8..12), field(12..16));
                let start = block.len();
                block.extend(data[buffer][offset..offset + length].iter().map(&map));
                bytes[4..8].copy_from_slice(&block[start..start + 4]);
                // A view addresses its buffer and offset as u32, and a block
                // stays below `VIEW_MAX_BLOCK_BYTES` unless one value alone
                // exceeds it, which its own u32 length bounds.
                bytes[8..12].copy_from_slice(&(blocks.len() as u32).to_le_bytes());
                bytes[12..16].copy_from_slice(&(start as u32).to_le_bytes());
            }
            views.push(u128::from_le_bytes(bytes));
        }
        if !block.is_empty() {
            blocks.push(Buffer::from_vec(block));
        }
        // SAFETY: lengths are unchanged; each long view addresses the mapped
        // copy of its value in `blocks`, its prefix copied from it; null rows
        // are empty inline views; mapped bytes stay valid UTF-8.
        Arc::new(unsafe {
            StringViewArray::new_unchecked(
                ScalarBuffer::from(views),
                Arc::from(blocks),
                nulls.cloned(),
            )
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PgAsciiCaseUdf {
    case: AsciiCase,
    signature: Signature,
}

impl PgAsciiCaseUdf {
    const UPPER: &str = "pg_ascii_upper";
    const LOWER: &str = "pg_ascii_lower";

    pub(super) fn upper() -> Arc<ScalarUDF> {
        Arc::clone(&UPPER)
    }

    pub(super) fn lower() -> Arc<ScalarUDF> {
        Arc::clone(&LOWER)
    }

    /// The UDF a physical plan names, which carries no other state.
    pub(super) fn by_name(name: &str) -> Option<Arc<ScalarUDF>> {
        match name {
            Self::UPPER => Some(Self::upper()),
            Self::LOWER => Some(Self::lower()),
            _ => None,
        }
    }

    pub(super) fn is_instance(udf: &ScalarUDF) -> bool {
        udf.inner().downcast_ref::<Self>().is_some()
    }

    fn udf(case: AsciiCase) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            case,
            signature: Signature::new(
                TypeSignature::Uniform(
                    1,
                    vec![DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View],
                ),
                Volatility::Immutable,
            ),
        }))
    }
}

impl ScalarUDFImpl for PgAsciiCaseUdf {
    fn name(&self) -> &str {
        match self.case {
            AsciiCase::Upper => Self::UPPER,
            AsciiCase::Lower => Self::LOWER,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> DataFusionResult<DataType> {
        argument_types.first().cloned().ok_or_else(|| {
            DataFusionError::Internal(
                "PostgreSQL ASCII case mapping takes one argument".to_owned(),
            )
        })
    }

    /// The input's type and nullability, as DataFusion's `upper` and
    /// `lower`: a value maps to a value, NULL to NULL.
    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> DataFusionResult<FieldRef> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Internal(
                "PostgreSQL ASCII case mapping takes one argument".to_owned(),
            ));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            input.data_type().clone(),
            input.is_nullable(),
        )))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(
        &self,
        arguments: ScalarFunctionArgs,
    ) -> DataFusionResult<ColumnarValue> {
        let [argument] = arguments.args.as_slice() else {
            return Err(DataFusionError::Internal(
                "PostgreSQL ASCII case mapping takes one argument".to_owned(),
            ));
        };
        match argument {
            ColumnarValue::Array(array) => {
                Ok(ColumnarValue::Array(self.case.map_array(array)?))
            }
            ColumnarValue::Scalar(scalar) => {
                let array = self.case.map_array(&scalar.to_array()?)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &array, 0,
                )?))
            }
        }
    }
}
