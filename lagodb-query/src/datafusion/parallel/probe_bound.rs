//! Wire form of `ProbeBoundExec`.

use std::any::Any;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{self, proto_error};
use prost::Message;

use crate::datafusion::join_planning::{ProbeBound, ProbeBoundExec};

const OPERATOR_LT: u32 = 1;
const OPERATOR_LT_EQ: u32 = 2;
const OPERATOR_GT: u32 = 3;
const OPERATOR_GT_EQ: u32 = 4;

#[derive(Clone, PartialEq, Message)]
pub(super) struct ProbeBoundProto {
    /// Carries the filter's identity, which the scans below share.
    #[prost(message, optional, boxed, tag = "1")]
    filter: Option<Box<protobuf::PhysicalExprNode>>,
    #[prost(message, repeated, tag = "2")]
    bounds: Vec<BoundProto>,
}

#[derive(Clone, PartialEq, Message)]
struct BoundProto {
    #[prost(uint64, tag = "1")]
    probe: u64,
    #[prost(uint32, tag = "2")]
    operator: u32,
    #[prost(uint64, tag = "3")]
    build: u64,
}

impl BoundProto {
    fn encode(bound: &ProbeBound) -> Result<Self> {
        let operator = match bound.operator() {
            Operator::Lt => OPERATOR_LT,
            Operator::LtEq => OPERATOR_LT_EQ,
            Operator::Gt => OPERATOR_GT,
            Operator::GtEq => OPERATOR_GT_EQ,
            found => {
                return Err(proto_error(format!("{found} bounds no probe column")));
            }
        };
        Ok(Self {
            probe: bound.probe().index() as u64,
            operator,
            build: bound.build() as u64,
        })
    }

    /// The u64 fields carry same-platform `usize` values written by `encode`.
    fn decode(&self, input: &Schema) -> Result<ProbeBound> {
        let operator = match self.operator {
            OPERATOR_LT => Operator::Lt,
            OPERATOR_LT_EQ => Operator::LtEq,
            OPERATOR_GT => Operator::Gt,
            OPERATOR_GT_EQ => Operator::GtEq,
            found => {
                return Err(proto_error(format!("unknown bound operator {found}")));
            }
        };
        let probe = self.probe as usize;
        Ok(ProbeBound::new(
            Column::new(input.field(probe).name(), probe),
            operator,
            self.build as usize,
        ))
    }
}

impl ProbeBoundProto {
    pub(super) fn encode_plan(
        plan: &ProbeBoundExec,
        codec: &dyn PhysicalExtensionCodec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Self> {
        Ok(Self {
            filter: Some(Box::new(
                proto_converter.physical_expr_to_proto(&plan.expression(), codec)?,
            )),
            bounds: plan
                .bounds()
                .iter()
                .map(BoundProto::encode)
                .collect::<Result<_>>()?,
        })
    }

    pub(super) fn decode_plan(
        self,
        input: &Arc<dyn ExecutionPlan>,
        ctx: &PhysicalPlanDecodeContext<'_>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let filter = self
            .filter
            .as_deref()
            .ok_or_else(|| proto_error("a bounded probe input has no filter"))?;
        let filter =
            proto_converter.proto_to_physical_expr(filter, schema.as_ref(), ctx)?;
        let filter = (filter as Arc<dyn Any + Send + Sync>)
            .downcast::<DynamicFilterPhysicalExpr>()
            .map_err(|_| {
                proto_error("a bounded probe input's filter is not dynamic")
            })?;
        let bounds = self
            .bounds
            .iter()
            .map(|bound| bound.decode(schema.as_ref()))
            .collect::<Result<_>>()?;
        ProbeBoundExec::with_filter(Arc::clone(input), bounds, filter)
            .map(|plan| Arc::new(plan) as Arc<dyn ExecutionPlan>)
    }
}
