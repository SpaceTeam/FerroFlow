use std::collections::HashMap;

use anyhow::{Context, Result, anyhow};

use crate::nodes::can_node::FieldInfo;
use crate::nodes::{FieldDescriptor, FieldKey, FieldKind, FieldSelector, NodeManager};

impl NodeManager<'_> {
    /// Resolves a field selector to a currently registered LiquidCAN field key.
    ///
    /// Raw-name and key resolution do not require a mapping. A mapped-name
    /// selector first resolves the configured alias and then resolves the
    /// resulting raw node/field identity against the runtime registry.
    pub fn resolve_field_key(&self, selector: &FieldSelector) -> Result<FieldKey> {
        match selector {
            FieldSelector::Key { key } => {
                // A selector is only resolved successfully when it points to a
                // field in the current registration state.
                self.field_descriptor(*key)?;
                Ok(*key)
            }
            FieldSelector::MappedName { mapped_name } => {
                let mapping = self
                    .mapping
                    .get_mapping_for_mapped_name(mapped_name)
                    .with_context(|| format!("no mapping exists for {mapped_name}"))?;

                self.resolve_raw_name(
                    mapping.node_name,
                    &mapping.mapping_entry.raw_field,
                    Some(mapping.mapping_entry.field_type),
                )
                .with_context(|| format!("mapped field {mapped_name} is not registered"))
            }
            FieldSelector::RawName {
                node_name,
                raw_field_name,
            } => self.resolve_raw_name(node_name, raw_field_name, None),
        }
    }

    /// Finds a registered field by node name and raw field name.
    ///
    /// With `kind`, only fields of that kind are considered. Without it, telemetry fields are
    /// searched before parameters.
    fn resolve_raw_name(
        &self,
        node_name: &str,
        raw_field_name: &str,
        kind: Option<FieldKind>,
    ) -> Result<FieldKey> {
        let node = self
            .can_nodes
            .iter()
            .find(|node| node.registration_info.device_name == node_name)
            .with_context(|| format!("no registered node found with name {node_name}"))?;

        let find_in = |fields: &HashMap<u8, FieldInfo>| {
            fields
                .iter()
                .find(|(_, field)| field.name == raw_field_name)
                .map(|(&field_id, _)| field_id)
        };
        let telemetry_id = (kind != Some(FieldKind::Parameter))
            .then(|| find_in(&node.telemetry_fields))
            .flatten();
        let field_id = telemetry_id
            .or_else(|| {
                (kind != Some(FieldKind::Telemetry))
                    .then(|| find_in(&node.parameter_fields))
                    .flatten()
            })
            .with_context(|| {
                format!(
                    "no registered field found with raw name {raw_field_name} in node {node_name}"
                )
            })?;

        Ok(FieldKey {
            node_id: *node.key(),
            field_id,
        })
    }

    /// Returns the current registered metadata for a field key.
    pub(super) fn field_descriptor(&self, key: FieldKey) -> Result<FieldDescriptor> {
        let node = self
            .can_nodes
            .get(&key.node_id)
            .with_context(|| format!("no registered node found with id {}", key.node_id))?;

        let (field, kind) = if let Some(field) = node.telemetry_fields.get(&key.field_id) {
            (field, FieldKind::Telemetry)
        } else if let Some(field) = node.parameter_fields.get(&key.field_id) {
            (field, FieldKind::Parameter)
        } else {
            return Err(anyhow!(
                "no registered field found with id {} in node {}",
                key.field_id,
                key.node_id
            ));
        };

        let mapped_name = self
            .mapping
            .get_mapping_for_raw_field_name(&node.registration_info.device_name, &field.name, kind)
            .map(|mapping| mapping.mapping_entry.name.clone());

        Ok(FieldDescriptor {
            key,
            node_name: node.registration_info.device_name.clone(),
            raw_field_name: field.name.clone(),
            mapped_name,
            kind,
            data_type: field.data_type,
        })
    }

    /// Finds the optional mapping bound by raw identity to a registered field.
    ///
    /// An invalid key is an error; a valid but unmapped field returns `Ok(None)`.
    pub(super) fn get_mapping_for_key(
        &self,
        key: FieldKey,
    ) -> Result<Option<crate::nodes::mapping::MappingLookupResult<'_>>> {
        let descriptor = self.field_descriptor(key)?;
        Ok(self.mapping.get_mapping_for_raw_field_name(
            &descriptor.node_name,
            &descriptor.raw_field_name,
            descriptor.kind,
        ))
    }
}
