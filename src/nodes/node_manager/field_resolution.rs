use anyhow::{Context, Result, ensure};

use crate::nodes::can_node::CanNode;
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
                let node_name = mapping.node_name;
                let raw_field_name = &mapping.mapping_entry.raw_field;

                let key = self
                    .resolve_raw_name(node_name, raw_field_name)
                    .with_context(|| format!("mapped field {mapped_name} is not registered"))?;

                // Sanity check: Does what we got (telemetry vs parameter) match what was declared in the mapping?
                let registered_kind = self.field_descriptor(key)?.kind;
                let mapped_kind = mapping.mapping_entry.field_type;
                ensure!(
                    registered_kind == mapped_kind,
                    "mapping {mapped_name} is declared as {mapped_kind:?} but {node_name}:{raw_field_name} is registered as {registered_kind:?}"
                );
                Ok(key)
            }
            FieldSelector::RawName {
                node_name,
                raw_field_name,
            } => self.resolve_raw_name(node_name, raw_field_name),
        }
    }

    /// Finds a registered field by node name and raw field name.
    fn resolve_raw_name(&self, node_name: &str, raw_field_name: &str) -> Result<FieldKey> {
        let node = self
            .can_nodes
            .iter()
            .find(|node| node.registration_info.device_name == node_name)
            .with_context(|| format!("no registered node found with name {node_name}"))?;

        let field_id = node
            .telemetry_fields
            .iter()
            .chain(node.parameter_fields.iter())
            .find(|(_, field)| field.name == raw_field_name)
            .map(|(&field_id, _)| field_id)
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
    pub fn field_descriptor(&self, key: FieldKey) -> Result<FieldDescriptor> {
        let node = self
            .can_nodes
            .get(&key.node_id)
            .with_context(|| format!("no registered node found with id {}", key.node_id))?;

        self.descriptor_from_node(key.node_id, &node, key.field_id)
            .with_context(|| {
                format!(
                    "no registered field found with id {} in node {}",
                    key.field_id, key.node_id
                )
            })
    }

    /// Builds a field's metadata from its already looked-up node, or `None` if the node has no
    /// such field.
    pub(super) fn descriptor_from_node(
        &self,
        node_id: u8,
        node: &CanNode,
        field_id: u8,
    ) -> Option<FieldDescriptor> {
        let (field, kind) = match node.telemetry_fields.get(&field_id) {
            Some(field) => (field, FieldKind::Telemetry),
            None => (node.parameter_fields.get(&field_id)?, FieldKind::Parameter),
        };

        let mapped_name = self
            .mapping
            .get_mapping_for_raw_field_name(&node.registration_info.device_name, &field.name, kind)
            .map(|mapping| mapping.mapping_entry.name.clone());

        Some(FieldDescriptor {
            key: FieldKey { node_id, field_id },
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

#[cfg(test)]
mod tests {

    use super::super::test_helpers::*;
    use super::*;
    use crate::events::EventDispatcher;

    use crate::nodes::mapping::Mapping;
    use crate::nodes::{FieldKey, FieldSelector};

    #[test]
    fn resolves_registered_fields_by_key_raw_name_and_mapped_name() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let expected = FieldKey {
            node_id: 5,
            field_id: 10,
        };
        assert_eq!(
            manager
                .resolve_field_key(&FieldSelector::from(expected))
                .unwrap(),
            expected
        );
        assert_eq!(
            manager
                .resolve_field_key(&field_selector("ECU:pressure_adc"))
                .unwrap(),
            expected
        );
        assert_eq!(
            manager
                .resolve_field_key(&field_selector("tank_pressure"))
                .unwrap(),
            expected
        );

        assert!(
            manager
                .resolve_field_key(&FieldSelector::from(FieldKey {
                    node_id: 5,
                    field_id: 99,
                }))
                .is_err()
        );
    }

    #[test]
    fn mapped_name_with_wrong_type_is_rejected() {
        let dispatcher = EventDispatcher::new();
        let mapping = Mapping::parse_mapping(
            r##"
[[mapping.ECU]]
name = "valve_opening"
type = "telemetry"
raw_field = "valve_raw"
"##,
        )
        .expect("mapping should parse");
        let manager = NodeManager::new(&dispatcher, mapping);
        // Registers valve_raw as a parameter.
        insert_test_node(&manager);

        let error = manager
            .resolve_field_key(&field_selector("valve_opening"))
            .expect_err("a mapping with the wrong type should not resolve");
        assert!(
            format!("{error:#}")
                .contains("declared as Telemetry but ECU:valve_raw is registered as Parameter"),
            "{error:#}"
        );

        // The mismatched mapping doesn't apply to the field anywhere else either.
        let fields = &manager.nodes_snapshot()[0].fields;
        let valve = fields.iter().find(|field| field.id == 20).unwrap();
        assert_eq!(valve.mapped_name, None);
    }
}
