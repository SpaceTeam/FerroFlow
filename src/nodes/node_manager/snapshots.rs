use crate::nodes::{FieldDescriptor, FieldKind, can_data_value_to_json};
use anyhow::Result;
use jiff::Timestamp;
use liquidcan::payloads::CanDataValue;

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
    pub kind: FieldKind,
}

/// The latest cached values of one node's fields of one kind (telemetry or parameters).
#[derive(Clone, Debug)]
pub struct NodeValuesSnapshot {
    pub id: u8,
    pub name: String,
    pub values: Vec<FieldValueSnapshot>,
}

#[derive(Clone, Debug)]
pub struct FieldValueSnapshot {
    pub id: u8,
    pub timestamp: Timestamp,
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
                    (&node.telemetry_fields, FieldKind::Telemetry),
                    (&node.parameter_fields, FieldKind::Parameter),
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

    /// The latest cached values of all telemetry fields, per node.
    pub fn telemetry_snapshot(&self) -> Vec<NodeValuesSnapshot> {
        self.values_snapshot(FieldKind::Telemetry)
    }

    /// The latest cached values of all parameters, per node.
    pub fn parameter_snapshot(&self) -> Vec<NodeValuesSnapshot> {
        self.values_snapshot(FieldKind::Parameter)
    }

    /// The latest cached values of all fields of one kind, per node, ordered by node and field ID.
    /// Nodes without a cached value of that kind are left out.
    fn values_snapshot(&self, kind: FieldKind) -> Vec<NodeValuesSnapshot> {
        let mut nodes: Vec<_> = self
            .can_nodes
            .iter()
            .filter_map(|node| {
                let node_id = *node.key();
                let fields = match kind {
                    FieldKind::Telemetry => &node.telemetry_fields,
                    FieldKind::Parameter => &node.parameter_fields,
                };
                // `values` caches telemetry and parameter values together.
                let mut values: Vec<_> = node
                    .values
                    .iter()
                    .filter(|entry| fields.contains_key(entry.key()))
                    .filter_map(|entry| {
                        let field = self.descriptor_from_node(node_id, &node, *entry.key())?;
                        let (timestamp, raw_value) = entry.value().clone();
                        Some(self.field_value_snapshot(&field, timestamp, &raw_value))
                    })
                    .collect();

                if values.is_empty() {
                    return None;
                }
                values.sort_by_key(|value| value.id);

                Some(NodeValuesSnapshot {
                    id: node_id,
                    name: node.registration_info.device_name.clone(),
                    values,
                })
            })
            .collect();
        nodes.sort_by_key(|node| node.id);
        nodes
    }

    /// Returns a snapshot of a field's latest cached value.
    pub fn field_value_snapshot_by_id(
        &self,
        node_id: u8,
        field_id: u8,
    ) -> Option<FieldValueSnapshot> {
        let node = self.can_nodes.get(&node_id)?;
        let field = self.descriptor_from_node(node_id, &node, field_id)?;
        let (timestamp, raw_value) = node.values.get(&field_id)?.clone();
        Some(self.field_value_snapshot(&field, timestamp, &raw_value))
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

    /// Builds the snapshot of one sample of a field.
    pub fn field_value_snapshot(
        &self,
        field: &FieldDescriptor,
        timestamp: Timestamp,
        raw_value: &CanDataValue,
    ) -> FieldValueSnapshot {
        let raw_json = can_data_value_to_json(raw_value);
        let mapping = self.mapping.get_mapping_for_raw_field_name(
            &field.node_name,
            &field.raw_field_name,
            field.kind,
        );

        let (mapped_name, name, value, unit, logical) = if let Some(mapping) = mapping {
            let mapped = mapping.mapping_entry.mapped_value(raw_value).ok();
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
                field.qualified_raw_name(),
                raw_json.clone(),
                String::new(),
                serde_json::Value::Null,
            )
        };

        FieldValueSnapshot {
            id: field.key.field_id,
            timestamp,
            node_name: field.node_name.clone(),
            name,
            raw_name: field.qualified_raw_name(),
            mapped_name,
            raw: raw_json,
            value,
            unit,
            logical,
        }
    }
}
