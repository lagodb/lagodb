//! Format-neutral Arrow `Struct` shape validation for 3-component `interval`
//! representations (`months`, `days`, `microseconds` as non-null `Int64`).

use arrow_schema::DataType;

const INTERVAL_STRUCT_FIELDS: [&str; 3] = ["months", "days", "microseconds"];

/// Validate that `data_type` is `Struct<months: Int64 not null, days: Int64 not null, microseconds: Int64 not null>`.
pub(crate) fn is_interval_struct_i64(data_type: &DataType) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    fields.len() == INTERVAL_STRUCT_FIELDS.len()
        && fields
            .iter()
            .zip(INTERVAL_STRUCT_FIELDS)
            .all(|(field, expected_name)| {
                field.name() == expected_name
                    && *field.data_type() == DataType::Int64
                    && !field.is_nullable()
            })
}
