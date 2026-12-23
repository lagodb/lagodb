//! Wire form of `PartitionedTopKExec`, which datafusion-proto does not encode.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::partitioned_topk::{
    PartitionedTopKExec, WindowFnKind,
};
use datafusion_proto::physical_plan::from_proto::parse_physical_sort_exprs;
use datafusion_proto::physical_plan::to_proto::serialize_physical_sort_exprs;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{self, proto_error};
use prost::Message;

const FUNCTION_ROW_NUMBER: u32 = 1;
const FUNCTION_RANK: u32 = 2;

/// The operator as `WindowTopNRule` builds it: for a row number or a rank,
/// which the window above it computes.
#[derive(Clone, PartialEq, Message)]
pub(super) struct PartitionedTopKProto {
    #[prost(message, repeated, tag = "1")]
    ordering: Vec<protobuf::PhysicalSortExprNode>,
    #[prost(uint64, tag = "2")]
    partition_keys: u64,
    #[prost(uint64, tag = "3")]
    fetch: u64,
    #[prost(uint32, tag = "4")]
    function: u32,
}

impl PartitionedTopKProto {
    pub(super) fn encode_plan(
        topk: &PartitionedTopKExec,
        codec: &dyn PhysicalExtensionCodec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Self> {
        let function = match topk.fn_kind() {
            WindowFnKind::RowNumber => FUNCTION_ROW_NUMBER,
            WindowFnKind::Rank => FUNCTION_RANK,
            WindowFnKind::DenseRank => {
                return Err(proto_error("a DENSE_RANK top-N has no wire form"));
            }
        };
        Ok(Self {
            ordering: serialize_physical_sort_exprs(
                topk.expr().iter().cloned(),
                codec,
                proto_converter,
            )?,
            partition_keys: topk.partition_prefix_len() as u64,
            fetch: topk.fetch() as u64,
            function,
        })
    }

    /// The u64 fields carry same-platform `usize` values written by
    /// `encode_plan`.
    pub(super) fn decode_plan(
        self,
        input: &Arc<dyn ExecutionPlan>,
        ctx: &PhysicalPlanDecodeContext<'_>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let function = match self.function {
            FUNCTION_ROW_NUMBER => WindowFnKind::RowNumber,
            FUNCTION_RANK => WindowFnKind::Rank,
            found => {
                return Err(proto_error(format!(
                    "unknown partitioned top-N function {found}"
                )));
            }
        };
        let ordering = LexOrdering::new(parse_physical_sort_exprs(
            &self.ordering,
            ctx,
            input.schema().as_ref(),
            proto_converter,
        )?)
        .ok_or_else(|| proto_error("a partitioned top-N has no ordering"))?;
        PartitionedTopKExec::try_new(
            Arc::clone(input),
            ordering,
            self.partition_keys as usize,
            self.fetch as usize,
            function,
        )
        .map(|plan| Arc::new(plan) as Arc<dyn ExecutionPlan>)
    }
}
