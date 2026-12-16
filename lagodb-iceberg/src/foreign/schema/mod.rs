mod binding;
mod creation;
mod definition;
mod type_mapping;

pub(crate) use binding::ForeignSchemaBinding;
pub(in crate::foreign) use creation::RemoteSchemaBuilder;
pub(in crate::foreign) use definition::ForeignTableSchema;
