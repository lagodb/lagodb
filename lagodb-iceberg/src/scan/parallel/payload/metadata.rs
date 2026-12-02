use serde_cbor::{from_slice, to_writer};

use super::TaskInventoryMetadata;
use crate::scan::ScanError;

/// Self-describing codec for Iceberg runtime metadata shared across participants.
///
/// CBOR is used because Iceberg's serde implementations require
/// `deserialize_any`, which rules out bincode, and because JSON cannot
/// round-trip the non-finite float literals that pushed predicates may hold.
pub(super) struct TaskInventoryMetadataCodec;

impl TaskInventoryMetadataCodec {
    pub(super) fn encode_into(
        output: &mut Vec<u8>,
        metadata: &TaskInventoryMetadata,
    ) -> Result<(), ScanError> {
        to_writer(output, metadata).map_err(|error| {
            ScanError::worker_payload(format!(
                "Iceberg task metadata encoding failed: {error}"
            ))
        })
    }

    pub(super) fn decode(input: &[u8]) -> Result<TaskInventoryMetadata, ScanError> {
        from_slice(input).map_err(|error| {
            ScanError::worker_payload(format!(
                "Iceberg task metadata decoding failed: {error}"
            ))
        })
    }
}
