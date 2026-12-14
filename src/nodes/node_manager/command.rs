use anyhow::{Context, Result, anyhow, bail};
use liquidcan::{
    CanMessage,
    payloads::{CanDataType, CanDataValue, FieldGetReqPayload, ParameterSetReqPayload},
};
use serde_json::Value;

use super::NodeManager;
use crate::events;
use crate::nodes::{FieldKey, FieldKind, FieldSelector};

impl NodeManager<'_> {
    /// Sends a `FieldGetReq` for a registered field.
    ///
    /// The response is processed asynchronously by the normal CAN message handler.
    pub fn request_value(&self, selector: &FieldSelector) -> Result<()> {
        let key = self.resolve_field_key(selector)?;
        self.request_field_value(key);
        Ok(())
    }

    /// Sends a `FieldGetReq` for a field that is known to be registered.
    pub(super) fn request_field_value(&self, key: FieldKey) {
        self.event_dispatcher
            .dispatch(events::Event::SendCanMessage {
                receiver_node_id: key.node_id,
                message: CanMessage::FieldGetReq {
                    payload: FieldGetReqPayload {
                        field_id: key.field_id,
                    },
                },
            });
    }

    /// Writes a mapped parameter value.
    ///
    /// The mapping is inverted and the result is converted to the field's
    /// registered CAN Datatype before a `ParameterSetReq` is sent.
    pub fn set_mapped_value(&self, selector: &FieldSelector, mapped_value: f64) -> Result<()> {
        let key = self.resolve_field_key(selector)?;
        let descriptor = self.field_descriptor(key)?;

        if descriptor.kind != FieldKind::Parameter {
            bail!(
                "field {} is not writable because it is not a parameter",
                descriptor.qualified_raw_name()
            );
        }

        let mapping = self.get_mapping_for_key(key)?.with_context(|| {
            format!(
                "no mapping exists for field {}",
                descriptor.qualified_raw_name()
            )
        })?;

        let raw_value = mapping
            .mapping_entry
            .raw_value_from_mapped(mapped_value, descriptor.data_type)?;
        self.dispatch_parameter_set(key, raw_value);

        Ok(())
    }

    /// Writes a raw parameter value.
    ///
    /// Raw writes only require registered field metadata; the field does not
    /// need to have a mapping.
    pub fn set_raw_value(&self, selector: &FieldSelector, value: Value) -> Result<()> {
        let key = self.resolve_field_key(selector)?;
        let descriptor = self.field_descriptor(key)?;

        if descriptor.kind != FieldKind::Parameter {
            bail!(
                "field {} is not writable because it is not a parameter",
                descriptor.qualified_raw_name()
            );
        }

        let raw_value = json_value_to_can_data_value(value, descriptor.data_type)?;
        self.dispatch_parameter_set(key, raw_value);

        Ok(())
    }

    /// Compatibility wrapper used by sequences.
    ///
    /// A qualified raw name writes a raw value. A mapped name writes a mapped
    /// value and applies the inverse mapping.
    pub fn set_value(&self, field_name: &str, value: Value) -> Result<()> {
        let selector = FieldSelector::from_name(field_name)?;
        match selector {
            FieldSelector::MappedName { .. } => {
                self.set_mapped_value(&selector, json_value_to_f64(&value)?)
            }
            FieldSelector::RawName { .. } => self.set_raw_value(&selector, value),
            FieldSelector::Key { .. } => {
                unreachable!("a parsed name cannot produce a key selector")
            }
        }
    }

    fn dispatch_parameter_set(&self, target: FieldKey, raw_value: CanDataValue) {
        self.event_dispatcher
            .dispatch(events::Event::SendCanMessage {
                receiver_node_id: target.node_id,
                message: CanMessage::ParameterSetReq {
                    payload: ParameterSetReqPayload {
                        parameter_id: target.field_id,
                        value: raw_value,
                    },
                },
            });
    }
}

pub fn json_value_to_can_data_value(
    value: serde_json::Value,
    data_type: CanDataType,
) -> Result<CanDataValue> {
    match data_type {
        CanDataType::Float32 => Ok(CanDataValue::Float32(json_value_to_f64(&value)? as f32)),
        CanDataType::Int32 => Ok(CanDataValue::Int32(json_value_to_integer(&value)?)),
        CanDataType::Int16 => Ok(CanDataValue::Int16(json_value_to_integer(&value)?)),
        CanDataType::Int8 => Ok(CanDataValue::Int8(json_value_to_integer(&value)?)),
        CanDataType::UInt32 => Ok(CanDataValue::UInt32(json_value_to_integer(&value)?)),
        CanDataType::UInt16 => Ok(CanDataValue::UInt16(json_value_to_integer(&value)?)),
        CanDataType::UInt8 => Ok(CanDataValue::UInt8(json_value_to_integer(&value)?)),
        CanDataType::Boolean => Ok(CanDataValue::Boolean(json_value_as_bool(&value)?)),
    }
}

fn json_value_to_f64(value: &serde_json::Value) -> Result<f64> {
    match value {
        Value::Number(num) => num
            .as_f64()
            .with_context(|| format!("expected numeric value, got {value}")),
        Value::Bool(b) => Ok(if *b { 1.0 } else { 0.0 }),
        _ => Err(anyhow!("expected numeric or boolean value, got {value}")),
    }
}

fn json_value_to_integer<T>(value: &serde_json::Value) -> Result<T>
where
    T: TryFrom<i64>,
    <T as TryFrom<i64>>::Error: std::fmt::Debug,
{
    let raw = match value {
        Value::Number(num) => num
            .as_i64()
            .with_context(|| format!("expected integer value, got {value}")),
        Value::Bool(b) => Ok(if *b { 1 } else { 0 }),
        _ => Err(anyhow!("expected integer or boolean value, got {value}")),
    }?;
    T::try_from(raw).map_err(|_| anyhow!("integer value {raw} is out of range"))
}

fn json_value_as_bool(value: &serde_json::Value) -> Result<bool> {
    match value {
        Value::Bool(b) => Ok(*b),
        Value::Number(num) => num
            .as_i64()
            .map(|value| value != 0)
            .with_context(|| format!("expected boolean-compatible value, got {value}")),
        _ => Err(anyhow!("expected boolean-compatible value, got {value}")),
    }
}
