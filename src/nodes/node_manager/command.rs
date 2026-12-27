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

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, time::Duration};

    use serde_json::json;

    use liquidcan::payloads::{CanDataType, CanDataValue, ParameterSetReqPayload};

    use super::super::test_helpers::*;
    use super::*;
    use crate::events::{Event, EventDispatcher, EventKind};
    use crate::nodes::can_node::{CanNode, FieldInfo, RegistrationInfo};
    use crate::nodes::mapping::Mapping;

    #[test]
    fn reads_and_requests_unmapped_fields_by_raw_name() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        insert_test_node(&manager);
        let selector = field_selector("ECU:pressure_adc");

        assert_eq!(
            manager.try_get_raw_value_for(&selector).unwrap(),
            Some(CanDataValue::UInt16(198))
        );
        assert!(manager.try_get_mapped_value_for(&selector).is_err());

        manager
            .request_value(&selector)
            .expect("unmapped raw field should be requestable");
        match rx.recv_timeout(Duration::from_millis(200)).unwrap() {
            Event::SendCanMessage {
                receiver_node_id,
                message: CanMessage::FieldGetReq { payload },
            } => {
                assert_eq!(receiver_node_id, 5);
                assert_eq!(payload.field_id, 10);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn writes_unmapped_parameters_by_raw_name() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        insert_test_node(&manager);

        manager
            .set_raw_value(&field_selector("ECU:valve_raw"), json!(42))
            .expect("unmapped raw parameter should be writable");

        assert_eq!(receive_parameter_set(&rx), (5, 20, CanDataValue::UInt8(42)));
    }

    #[test]
    fn writes_mapped_parameter_values_as_raw_can_values() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        manager
            .set_mapped_value(&field_selector("valve_opening"), 60.0)
            .expect("mapped parameter should be writable");

        assert_eq!(
            receive_parameter_set(&rx),
            (5, 20, CanDataValue::UInt8(100))
        );
    }

    #[test]
    fn writes_raw_parameter_values() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        manager
            .set_raw_value(&field_selector("valve_opening"), json!(42))
            .expect("raw parameter should be writable");

        assert_eq!(receive_parameter_set(&rx), (5, 20, CanDataValue::UInt8(42)));
    }

    #[test]
    fn set_value_routes_mapped_and_raw_names() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        manager
            .set_value("valve_opening", json!(60.0))
            .expect("mapped parameter should be writable through generic setter");
        assert_eq!(
            receive_parameter_set(&rx),
            (5, 20, CanDataValue::UInt8(100))
        );

        manager
            .set_value("ECU:valve_raw", json!(42))
            .expect("raw parameter should be writable through generic setter");
        assert_eq!(receive_parameter_set(&rx), (5, 20, CanDataValue::UInt8(42)));
    }

    #[test]
    fn set_value_accepts_boolean_mapped_input() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, boolean_test_mapping());
        insert_boolean_test_node(&manager);

        manager
            .set_value("pump_enabled", json!(true))
            .expect("boolean mapped value should be accepted");
        assert_eq!(
            receive_parameter_set(&rx),
            (5, 30, CanDataValue::Boolean(true))
        );

        manager
            .set_value("pump_enabled", json!(false))
            .expect("boolean mapped value should be accepted");
        assert_eq!(
            receive_parameter_set(&rx),
            (5, 30, CanDataValue::Boolean(false))
        );
    }

    #[test]
    fn requests_field_get_for_mapped_values() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        manager
            .request_value(&field_selector("tank_pressure"))
            .expect("mapped field should be requestable");

        let event = rx
            .recv_timeout(Duration::from_millis(200))
            .expect("send event should be dispatched");

        match event {
            Event::SendCanMessage {
                receiver_node_id,
                message: CanMessage::FieldGetReq { payload },
            } => {
                assert_eq!(receiver_node_id, 5);
                assert_eq!(payload.field_id, 10);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn set_value_rejects_telemetry_values() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let err = manager
            .set_mapped_value(&field_selector("tank_pressure"), 10.0)
            .expect_err("telemetry mappings should not be writable");
        assert!(err.to_string().contains("is not writable"));

        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));

        let err = manager
            .set_raw_value(&field_selector("tank_pressure"), json!(1))
            .expect_err("telemetry mappings should not be writable");
        assert!(err.to_string().contains("is not writable"));

        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn set_mapped_value_rejects_nan() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        assert!(
            manager
                .set_mapped_value(&field_selector("valve_opening"), f64::NAN)
                .is_err()
        );
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn set_mapped_value_rejects_out_of_range() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let err = manager
            .set_mapped_value(&field_selector("valve_opening"), 1000.0)
            .expect_err("out of range values should fail");
        assert!(err.to_string().contains("out of range"));

        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn set_mapped_value_rejects_fractional_for_integer_type() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let err = manager
            .set_mapped_value(&field_selector("valve_opening"), 10.1)
            .expect_err("fractional inverse-mapped raw values should fail");
        assert!(err.to_string().contains("is not an integer"));

        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn request_value_errors_when_unregistered() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-send-listener");

        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let err = manager
            .request_value(&field_selector("tank_temp"))
            .expect_err("unregistered mappings should error");
        assert_eq!(err.to_string(), "mapped field tank_temp is not registered");

        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }

    fn boolean_test_mapping() -> Mapping {
        Mapping::parse_mapping(
            r##"
[[mapping.ECU]]
name = "pump_enabled"
type = "parameter"
raw_field = "pump_enable_raw"
"##,
        )
        .expect("mapping should parse")
    }

    fn insert_boolean_test_node(manager: &NodeManager<'_>) {
        let mut node = CanNode::new(RegistrationInfo {
            telemetry_count: 0,
            parameter_count: 1,
            firmware_hash: 0,
            protocol_hash: 0,
            device_name: "ECU".to_string(),
        });
        node.parameter_fields.insert(
            30,
            FieldInfo {
                data_type: CanDataType::Boolean,
                name: "pump_enable_raw".to_string(),
            },
        );

        manager.can_nodes.insert(5, node);
    }

    fn receive_parameter_set(rx: &mpsc::Receiver<Event>) -> (u8, u8, CanDataValue) {
        let event = rx
            .recv_timeout(Duration::from_millis(200))
            .expect("send event should be dispatched");

        match event {
            Event::SendCanMessage {
                receiver_node_id,
                message:
                    CanMessage::ParameterSetReq {
                        payload:
                            ParameterSetReqPayload {
                                parameter_id,
                                value,
                            },
                    },
            } => (receiver_node_id, parameter_id, value),
            other => panic!("unexpected event: {other:?}"),
        }
    }
}
