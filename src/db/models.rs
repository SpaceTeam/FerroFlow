use diesel::prelude::*;
use jiff::Timestamp;
use liquidcan::payloads::CanDataType;
use serde_json::Value;

use super::timescale_schema::field_logs;
use crate::nodes::{FieldKind, FieldUpdate, FieldUpdateSource, can_data_value_to_json};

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
    pub field_kind: FieldKind,
    pub data_type: DataType,
    pub source: FieldUpdateSource,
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
            field_kind: update.field.kind,
            data_type: update.field.data_type.into(),
            source: update.source,
        }
    }
}

/// A field's registered CAN data type. Mirrors [`CanDataType`], which is defined in LiquidCAN and
/// therefore can't implement diesel's traits here.
#[derive(Clone, Copy, Debug, Eq, PartialEq, diesel::types::Enum)]
#[diesel(sql_type = diesel::sql_types::Text)]
#[diesel(rename_all = "lowercase")]
pub enum DataType {
    Float32,
    Int32,
    Int16,
    Int8,
    UInt32,
    UInt16,
    UInt8,
    Boolean,
}

impl From<CanDataType> for DataType {
    fn from(data_type: CanDataType) -> Self {
        match data_type {
            CanDataType::Float32 => DataType::Float32,
            CanDataType::Int32 => DataType::Int32,
            CanDataType::Int16 => DataType::Int16,
            CanDataType::Int8 => DataType::Int8,
            CanDataType::UInt32 => DataType::UInt32,
            CanDataType::UInt16 => DataType::UInt16,
            CanDataType::UInt8 => DataType::UInt8,
            CanDataType::Boolean => DataType::Boolean,
        }
    }
}
