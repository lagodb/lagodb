//! Scalar subqueries of a parallel run.
//!
//! Serially, a scalar subquery is DataFusion's own: `ScalarSubqueryExec` runs
//! its plan once and hands the value to the expressions reading it. Its
//! physical expression decodes only inside that node, and a distributed plan
//! splits the node from the plans it wraps, so a parallel run computes each
//! scalar subquery as a pre-stage of its own instead: run to completion over
//! the workers before the plans reading it, its one value set in the run's
//! [`ScalarSlot`]. A reader is [`ScalarSlotUdf`], which returns the value;
//! the coordinator encodes each task's plan when it dispatches it, after every
//! pre-stage before it finished, so a worker receives the value itself.

use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_proto::protobuf::{self, proto_error};
use lagodb_core::query_contract::ScalarId;
use prost::Message;

/// One scalar subquery's value in one run, set once its pre-stage finished.
#[derive(Debug, Clone)]
pub(in crate::datafusion) struct ScalarSlot {
    id: ScalarId,
    value: Arc<OnceLock<ScalarValue>>,
}

impl ScalarSlot {
    pub(in crate::datafusion) fn new(id: ScalarId) -> Self {
        Self {
            id,
            value: Arc::default(),
        }
    }

    pub(in crate::datafusion) const fn id(&self) -> ScalarId {
        self.id
    }

    fn resolved(id: ScalarId, value: ScalarValue) -> Self {
        Self {
            id,
            value: Arc::new(OnceLock::from(value)),
        }
    }

    /// Set the value from the rows of the pre-stage: the one row its shape
    /// proves ([`ScalarSubquery`](crate::plan::ScalarSubquery)).
    pub(in crate::datafusion) fn commit(
        &self,
        batches: &[RecordBatch],
    ) -> Result<()> {
        let batch = batches
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "scalar subquery {} returned no row",
                    self.id.index()
                ))
            })?;
        let value = ScalarValue::try_from_array(batch.column(0), 0)?;
        self.value.set(value).map_err(|_| {
            DataFusionError::Internal(format!(
                "scalar subquery {} was computed twice in one run",
                self.id.index()
            ))
        })
    }

    fn value(&self) -> Result<&ScalarValue> {
        self.value.get().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "scalar subquery {} is read before its pre-stage finished",
                self.id.index()
            ))
        })
    }
}

/// A scalar subquery's value, read from its slot.
#[derive(Debug)]
pub(in crate::datafusion) struct ScalarSlotUdf {
    slot: ScalarSlot,
    data_type: DataType,
    signature: Signature,
}

#[derive(Clone, PartialEq, Message)]
struct ScalarSlotProto {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(message, optional, tag = "2")]
    value: Option<protobuf::ScalarValue>,
}

impl ScalarSlotUdf {
    pub(in crate::datafusion) const NAME: &str = "pg_scalar_subquery";

    pub(in crate::datafusion) fn udf(
        slot: ScalarSlot,
        data_type: DataType,
    ) -> ScalarUDF {
        ScalarUDF::from(Self {
            slot,
            data_type,
            // The value is fixed for the run but unknown while the plan is
            // optimized: `should_evaluate_const` keeps it from folding.
            signature: Signature::nullary(Volatility::Stable),
        })
    }

    /// The slot's id and value: the coordinator dispatches a plan reading it
    /// after its pre-stage finished.
    pub(in crate::datafusion) fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        let value =
            protobuf::ScalarValue::try_from(self.slot.value()?).map_err(|error| {
                proto_error(format!(
                    "failed to encode a scalar subquery value: {error}"
                ))
            })?;
        ScalarSlotProto {
            id: self.slot.id.index() as u64,
            value: Some(value),
        }
        .encode(buf)
        .map_err(|error| {
            proto_error(format!("failed to encode a scalar subquery: {error}"))
        })
    }

    /// The u64 carries a same-platform `usize` written by `encode`.
    pub(in crate::datafusion) fn decode(buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        let proto = ScalarSlotProto::decode(buf).map_err(|error| {
            proto_error(format!("failed to decode a scalar subquery: {error}"))
        })?;
        let value = proto
            .value
            .as_ref()
            .ok_or_else(|| proto_error("a scalar subquery has no value"))?;
        let value = ScalarValue::try_from(value).map_err(|error| {
            proto_error(format!("failed to decode a scalar subquery value: {error}"))
        })?;
        let data_type = value.data_type();
        let slot =
            ScalarSlot::resolved(ScalarId::from_index(proto.id as usize), value);
        Ok(Arc::new(Self::udf(slot, data_type)))
    }
}

impl PartialEq for ScalarSlotUdf {
    fn eq(&self, other: &Self) -> bool {
        self.slot.id == other.slot.id && self.data_type == other.data_type
    }
}

impl Eq for ScalarSlotUdf {}

impl Hash for ScalarSlotUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.slot.id.hash(state);
        self.data_type.hash(state);
    }
}

impl ScalarUDFImpl for ScalarSlotUdf {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(self.data_type.clone())
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn invoke_with_args(
        &self,
        _arguments: ScalarFunctionArgs,
    ) -> Result<ColumnarValue> {
        self.slot.value().cloned().map(ColumnarValue::Scalar)
    }
}
