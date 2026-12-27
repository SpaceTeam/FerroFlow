//! Reading cached raw, mapped and logical field values.

use anyhow::{Context, Result};
use liquidcan::payloads::CanDataValue;

use crate::nodes::mapping::{LogicalValue, MappedValue, can_data_value_to_f64};
use crate::nodes::{FieldKey, FieldSelector};

use super::NodeManager;

impl NodeManager<'_> {
    /// Takes a raw or mapped field name and returns its numeric value.
    ///
    /// Qualified raw names return the raw numeric value. Mapped names return the
    /// value after applying the configured mapping.
    pub fn try_get_value(&self, field_name: &str) -> Result<Option<MappedValue>> {
        let selector = FieldSelector::from_name(field_name)?;
        match selector {
            FieldSelector::MappedName { .. } => {
                self.try_get_mapped_value_for(&selector).with_context(|| {
                    format!("failed to get mapped value for field name '{field_name}'")
                })
            }
            FieldSelector::RawName { .. } => {
                let Some(raw_value) = self.try_get_raw_value_for(&selector).with_context(|| {
                    format!("failed to get raw value for field name '{field_name}'")
                })?
                else {
                    return Ok(None);
                };

                let numerical_representation =
                    can_data_value_to_f64(&raw_value).with_context(|| {
                        format!("failed to convert raw value for field name '{field_name}' to f64")
                    })?;

                Ok(Some(MappedValue {
                    value: numerical_representation,
                    unit: String::new(),
                }))
            }
            FieldSelector::Key { .. } => {
                unreachable!("a parsed name cannot produce a key selector")
            }
        }
    }

    /// Convenience wrapper around `try_get_value` that treats errors as missing values.
    pub fn get_value(&self, field_name: &str) -> Option<MappedValue> {
        self.try_get_value(field_name).ok().flatten()
    }

    /// Returns the latest cached raw CAN value selected by a legacy field name.
    ///
    /// This does not send a CAN request. Call `request_value` first if a fresh value is needed.
    ///
    /// Use this `try_` variant to distinguish missing values from invalid mappings or fields
    /// that have not registered yet.
    pub fn try_get_raw_value(&self, field_name: &str) -> Result<Option<CanDataValue>> {
        let selector = FieldSelector::from_name(field_name)?;
        self.try_get_raw_value_for(&selector)
    }

    /// Returns the latest cached raw CAN value without requiring a mapping.
    pub fn try_get_raw_value_for(&self, selector: &FieldSelector) -> Result<Option<CanDataValue>> {
        let key = self.resolve_field_key(selector)?;
        Ok(self.latest_raw_value(key))
    }

    /// Convenience wrapper around `try_get_raw_value` that treats errors as missing values.
    pub fn get_raw_value(&self, field_name: &str) -> Option<CanDataValue> {
        self.try_get_raw_value(field_name).ok().flatten()
    }

    /// Returns the latest cached mapped value selected by a legacy field name.
    ///
    /// `Ok(None)` means the mapping and raw field exist, but no value has been received yet.
    pub fn try_get_mapped_value(&self, field_name: &str) -> Result<Option<MappedValue>> {
        let selector = FieldSelector::from_name(field_name)?;
        self.try_get_mapped_value_for(&selector)
    }

    /// Returns the latest mapped value for a field selector.
    pub fn try_get_mapped_value_for(
        &self,
        selector: &FieldSelector,
    ) -> Result<Option<MappedValue>> {
        let key = self.resolve_field_key(selector)?;
        let mapping = self
            .get_mapping_for_key(key)?
            .with_context(|| format!("field {:?} has no mapping", key))?;
        let Some(raw_value) = self.latest_raw_value(key) else {
            return Ok(None);
        };

        Ok(Some(mapping.mapping_entry.mapped_value(&raw_value)?))
    }

    /// Convenience wrapper around `try_get_mapped_value` that treats errors as missing values.
    pub fn get_mapped_value(&self, field_name: &str) -> Option<MappedValue> {
        self.try_get_mapped_value(field_name).ok().flatten()
    }

    /// Returns the logical value associated with the current mapped value.
    ///
    /// Logical values are derived from the configured range table. If the mapping has no logical
    /// rules, this returns `Ok(None)` even when a mapped numeric value is available.
    pub fn try_get_logical_value(&self, field_name: &str) -> Result<Option<LogicalValue>> {
        let selector = FieldSelector::from_name(field_name)?;
        self.try_get_logical_value_for(&selector)
    }

    /// Returns the logical value associated with a field's current mapped value.
    /// Logical values are derived from the configured range table. If the mapping has no logical
    /// rules, this returns `Ok(None)` even when a mapped numeric value is available.
    pub fn try_get_logical_value_for(
        &self,
        selector: &FieldSelector,
    ) -> Result<Option<LogicalValue>> {
        let key = self.resolve_field_key(selector)?;
        let mapping = self
            .get_mapping_for_key(key)?
            .with_context(|| format!("field {:?} has no mapping", key))?;
        let Some(raw_value) = self.latest_raw_value(key) else {
            return Ok(None);
        };
        let mapped_value = mapping.mapping_entry.mapped_value(&raw_value)?;

        Ok(mapping.mapping_entry.logical_value(mapped_value.value))
    }

    /// Convenience wrapper around `try_get_logical_value` that treats errors as missing values.
    pub fn get_logical_value(&self, field_name: &str) -> Option<LogicalValue> {
        self.try_get_logical_value(field_name).ok().flatten()
    }

    fn latest_raw_value(&self, key: FieldKey) -> Option<CanDataValue> {
        self.can_nodes
            .get(&key.node_id)
            .and_then(|node| node.values.get(&key.field_id).map(|value| value.1.clone()))
    }
}

#[cfg(test)]
mod tests {

    use liquidcan::payloads::CanDataValue;

    use super::super::test_helpers::*;
    use super::*;
    use crate::common::clock;
    use crate::events::EventDispatcher;

    #[test]
    fn reads_raw_mapped_and_logical_values_by_mapping_name() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        assert_eq!(
            manager.get_raw_value("tank_pressure"),
            Some(CanDataValue::UInt16(198))
        );

        let mapped = manager
            .get_mapped_value("tank_pressure")
            .expect("mapped value should be available");
        assert_eq!(mapped.value, 100.0);
        assert_eq!(mapped.unit, "bar");

        let logical = manager
            .get_logical_value("tank_pressure")
            .expect("logical value should be available");
        assert_eq!(logical.value, toml::Value::String("High".to_string()));

        let non_existant_mapped = manager.try_get_mapped_value("non_existent");
        assert!(
            non_existant_mapped
                .is_err_and(|e| { e.to_string() == "no mapping exists for non_existent" })
        );

        let non_existant_logical = manager.try_get_logical_value("non_existent");
        assert!(
            non_existant_logical
                .is_err_and(|e| { e.to_string() == "no mapping exists for non_existent" })
        );

        let non_existant_raw = manager.try_get_raw_value("non_existent");
        assert!(
            non_existant_raw
                .is_err_and(|e| { e.to_string() == "no mapping exists for non_existent" })
        );

        let non_registered_mapped = manager.try_get_mapped_value("tank_temp");
        assert!(
            non_registered_mapped
                .is_err_and(|e| { e.to_string() == "mapped field tank_temp is not registered" })
        );
    }

    #[test]
    fn try_get_mapped_value_returns_ok_none_when_no_value_cached() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        assert_eq!(manager.try_get_raw_value("valve_opening").unwrap(), None);
        assert_eq!(manager.try_get_mapped_value("valve_opening").unwrap(), None);
        assert_eq!(
            manager.try_get_logical_value("valve_opening").unwrap(),
            None
        );
    }

    #[test]
    fn get_value_reads_mapped_names_as_mapped_and_raw_names_as_numeric_raw() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let mapped = manager
            .try_get_value("tank_pressure")
            .expect("mapped lookup should succeed")
            .expect("mapped value should be cached");
        assert_eq!(mapped.value, 100.0);
        assert_eq!(mapped.unit, "bar");

        let raw = manager
            .try_get_value("ECU:pressure_adc")
            .expect("raw lookup should succeed")
            .expect("raw value should be cached");
        assert_eq!(raw.value, 198.0);
        assert_eq!(raw.unit, "");

        assert_eq!(manager.try_get_value("ECU:valve_raw").unwrap(), None);
        assert_eq!(manager.get_value("non_existent"), None);
        assert_eq!(manager.get_value("ECU:missing_raw"), None);
    }

    #[test]
    fn try_get_value_reports_raw_values_that_cannot_be_converted_to_numbers() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        manager
            .can_nodes
            .get(&5)
            .expect("node should exist")
            .values
            .insert(10, (clock::now(), CanDataValue::Raw(vec![1, 2, 3])));

        let err = manager
            .try_get_value("ECU:pressure_adc")
            .expect_err("raw bytes should not convert to a generic numeric value");
        assert!(format!("{err:#}").contains("failed to convert raw value"));
        assert_eq!(manager.get_value("ECU:pressure_adc"), None);
    }

    #[test]
    fn get_returns_none_on_missing_mapping_or_unregistered() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        assert_eq!(manager.get_raw_value("non_existent"), None);
        assert_eq!(manager.get_mapped_value("non_existent"), None);
        assert_eq!(manager.get_logical_value("non_existent"), None);

        // mapping exists but is not registered on the inserted test node
        assert_eq!(manager.get_raw_value("tank_temp"), None);
        assert_eq!(manager.get_mapped_value("tank_temp"), None);
        assert_eq!(manager.get_logical_value("tank_temp"), None);
    }
}
