use diesel::prelude::*;
use jiff::Timestamp;
use liquidcan::payloads::CanDataType;
use serde_json::Value;

use super::timescale_schema::field_logs;
use crate::nodes::{FieldUpdate, can_data_value_to_json};

#[derive(Insertable, Debug, Clone)]
#[diesel(table_name = field_logs)]
pub struct FieldLog {
    pub timestamp: Timestamp,
    pub node_id: i16,
    pub field_id: i16,
    pub field_name: String,
    pub field_value: Value,
    pub node_name: String,
    pub mapped_name: Option<String>,
    /// `telemetry` or `parameter`.
    pub field_kind: String,
    /// The field's registered CAN data type, e.g. `uint16`.
    pub data_type: String,
    /// What caused the update, e.g. `telemetry_update`.
    pub source: String,
}

impl From<&FieldUpdate> for FieldLog {
    fn from(update: &FieldUpdate) -> Self {
        Self {
            timestamp: update.timestamp,
            node_id: update.field.key.node_id as i16,
            field_id: update.field.key.field_id as i16,
            field_name: update.field.raw_field_name.clone(),
            field_value: can_data_value_to_json(&update.value),
            node_name: update.field.node_name.clone(),
            mapped_name: update.field.mapped_name.clone(),
            field_kind: update.field.kind.as_str().to_owned(),
            data_type: data_type_name(update.field.data_type).to_owned(),
            source: update.source.as_str().to_owned(),
        }
    }
}

fn data_type_name(data_type: CanDataType) -> &'static str {
    match data_type {
        CanDataType::Float32 => "float32",
        CanDataType::Int32 => "int32",
        CanDataType::Int16 => "int16",
        CanDataType::Int8 => "int8",
        CanDataType::UInt32 => "uint32",
        CanDataType::UInt16 => "uint16",
        CanDataType::UInt8 => "uint8",
        CanDataType::Boolean => "boolean",
    }
}
