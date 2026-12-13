use diesel::prelude::*;
use jiff::Timestamp;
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
}

impl From<&FieldUpdate> for FieldLog {
    fn from(update: &FieldUpdate) -> Self {
        Self {
            timestamp: update.timestamp,
            node_id: update.field.key.node_id as i16,
            field_id: update.field.key.field_id as i16,
            field_name: update.field.raw_field_name.clone(),
            field_value: can_data_value_to_json(&update.value),
        }
    }
}
