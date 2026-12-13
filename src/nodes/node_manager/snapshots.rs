use crate::nodes::mapping::FieldType;
use anyhow::Result;
use chrono::DateTime;
use chrono::Utc;
use liquidcan::payloads::CanDataValue;

use super::super::can_node::CanNode;
use super::NodeManager;

#[derive(Clone, Debug)]
pub struct NodeSnapshot {
    pub id: u8,
    pub name: String,
    pub fields: Vec<FieldSnapshot>,
}

#[derive(Clone, Debug)]
pub struct FieldSnapshot {
    pub id: u8,
    pub name: String,
    pub raw_name: String,
    pub mapped_name: Option<String>,
    pub kind: FieldType,
}

#[derive(Clone, Debug)]
pub struct NodeTelemetrySnapshot {
    pub id: u8,
    pub name: String,
    pub telemetry: Vec<FieldValueSnapshot>,
}

#[derive(Clone, Debug)]
pub struct FieldValueSnapshot {
    pub id: u8,
    pub timestamp: DateTime<Utc>,
    pub node_name: String,
    pub raw_name: String,
    pub mapped_name: Option<String>,
    pub name: String,
    pub raw: serde_json::Value,
    pub value: serde_json::Value,
    pub unit: String,
    pub logical: serde_json::Value,
}
impl<'a> NodeManager<'a> {
    //TODO move somewhere else
    pub fn raw_field_name_mapper(node_name: &str, raw_name: &str) -> String {
        format!("{}:{}", node_name, raw_name)
    }
    /// maps the mapped name to the raw name, if no mapping exists
    pub fn field_name_mapper(node_name: &str, mapped_name: Option<&str>, raw_name: &str) -> String {
        match mapped_name {
            None => {
                format!("{}:{}", node_name, raw_name)
            }
            Some(mapped_name) => mapped_name.to_string(),
        }
    }
    pub fn nodes_snapshot(&self) -> Vec<NodeSnapshot> {
        let mut nodes = self
            .can_nodes
            .iter()
            .map(|node| {
                let node_id = *node.key();
                let node_name = node.registration_info.device_name.clone();
                let mut fields = Vec::new();

                for (node_fields, field_type) in [
                    (&node.telemetry_fields, FieldType::Telemetry),
                    (&node.parameter_fields, FieldType::Parameter),
                ] {
                    fields.extend(node_fields.iter().map(|(&id, field)| {
                        // TODO: we should avoid having to look up the mapping every time
                        let mapped_name = self
                            .mapping
                            .get_mapping_for_raw_field_name(&node_name, &field.name, field_type)
                            .map(|mapping| mapping.mapping_entry.name.clone());

                        let name = Self::field_name_mapper(
                            &node_name,
                            mapped_name.as_deref(),
                            &field.name,
                        );
                        FieldSnapshot {
                            id,
                            name,
                            raw_name: Self::raw_field_name_mapper(&node_name, &field.name),
                            mapped_name,
                            kind: field_type,
                        }
                    }))
                }

                NodeSnapshot {
                    id: node_id,
                    name: node_name,
                    fields,
                }
            })
            .collect::<Vec<_>>();
        nodes.sort_by_key(|node| node.id);
        nodes
    }

    pub fn telemetry_snapshot(&self) -> Vec<NodeTelemetrySnapshot> {
        self.can_nodes
            .iter()
            .filter_map(|node| {
                // `values` also caches parameters (from field get responses); only telemetry
                // fields belong in a telemetry snapshot.
                let telemetry = node
                    .values
                    .iter()
                    .filter(|entry| node.telemetry_fields.contains_key(entry.key()))
                    .filter_map(|entry| {
                        let (timestamp, raw_value) = entry.value().clone();
                        self.field_value_snapshot_from_sample(
                            &node,
                            *entry.key(),
                            timestamp,
                            raw_value,
                        )
                    })
                    .collect::<Vec<_>>();

                if telemetry.is_empty() {
                    return None;
                }

                Some(NodeTelemetrySnapshot {
                    id: *node.key(),
                    name: node.registration_info.device_name.clone(),
                    telemetry,
                })
            })
            .collect()
    }

    pub fn field_value_snapshot_by_id(
        &self,
        node_id: u8,
        field_id: u8,
    ) -> Option<FieldValueSnapshot> {
        self.can_nodes
            .get(&node_id)
            .and_then(|node| self.field_value_snapshot_from_node(&node, field_id))
    }

    /// Builds a snapshot for the given sample instead of the latest cached value, e.g. for the
    /// sample carried by a field update event.
    pub fn field_value_snapshot_for_sample(
        &self,
        node_id: u8,
        field_id: u8,
        timestamp: DateTime<Utc>,
        raw_value: CanDataValue,
    ) -> Option<FieldValueSnapshot> {
        self.can_nodes.get(&node_id).and_then(|node| {
            self.field_value_snapshot_from_sample(&node, field_id, timestamp, raw_value)
        })
    }

    pub fn field_value_snapshot_by_mapped_name(
        &self,
        mapped_name: &str,
    ) -> Result<Option<FieldValueSnapshot>> {
        let key = self.resolve_field_key(&crate::nodes::FieldSelector::MappedName {
            mapped_name: mapped_name.to_owned(),
        })?;

        Ok(self.field_value_snapshot_by_id(key.node_id, key.field_id))
    }

    pub(super) fn can_data_value_to_json(value: CanDataValue) -> serde_json::Value {
        match value {
            CanDataValue::Float32(v) => serde_json::json!(v),
            CanDataValue::Int32(v) => serde_json::json!(v),
            CanDataValue::Int16(v) => serde_json::json!(v),
            CanDataValue::Int8(v) => serde_json::json!(v),
            CanDataValue::UInt32(v) => serde_json::json!(v),
            CanDataValue::UInt16(v) => serde_json::json!(v),
            CanDataValue::UInt8(v) => serde_json::json!(v),
            CanDataValue::Boolean(v) => serde_json::json!(v),
            CanDataValue::Raw(items) => serde_json::json!(items),
        }
    }

    fn field_value_snapshot_from_node(
        &self,
        node: &CanNode,
        field_id: u8,
    ) -> Option<FieldValueSnapshot> {
        let (timestamp, raw_value) = node.values.get(&field_id)?.clone();
        self.field_value_snapshot_from_sample(node, field_id, timestamp, raw_value)
    }

    fn field_value_snapshot_from_sample(
        &self,
        node: &CanNode,
        field_id: u8,
        timestamp: DateTime<Utc>,
        raw_value: CanDataValue,
    ) -> Option<FieldValueSnapshot> {
        let node_name = &node.registration_info.device_name;
        let (field, kind) = match node.telemetry_fields.get(&field_id) {
            Some(field) => (field, FieldType::Telemetry),
            None => (node.parameter_fields.get(&field_id)?, FieldType::Parameter),
        };

        let raw_json = Self::can_data_value_to_json(raw_value.clone());
        let mapping = self
            .mapping
            .get_mapping_for_raw_field_name(node_name, &field.name, kind);

        let (mapped_name, name, value, unit, logical) = if let Some(mapping) = mapping {
            let mapped = mapping.mapping_entry.mapped_value(&raw_value).ok();
            let value = mapped
                .as_ref()
                .map(|mapped| serde_json::json!(mapped.value))
                .unwrap_or_else(|| raw_json.clone());
            let unit = mapped
                .as_ref()
                .map(|mapped| mapped.unit.clone())
                .unwrap_or_default();
            let logical = mapped
                .and_then(|mapped| mapping.mapping_entry.logical_value(mapped.value))
                .and_then(|logical| serde_json::to_value(logical.value).ok())
                .unwrap_or(serde_json::Value::Null);

            (
                Some(mapping.mapping_entry.name.clone()),
                mapping.mapping_entry.name.clone(),
                value,
                unit,
                logical,
            )
        } else {
            (
                None,
                Self::field_name_mapper(node_name, None, &field.name),
                raw_json.clone(),
                String::new(),
                serde_json::Value::Null,
            )
        };

        Some(FieldValueSnapshot {
            id: field_id,
            timestamp,
            node_name: node_name.clone(),
            name,
            raw_name: Self::raw_field_name_mapper(node_name, &field.name),
            mapped_name,
            raw: raw_json,
            value,
            unit,
            logical,
        })
    }
}
