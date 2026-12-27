//! New field values received from nodes, and how they reach the cache.

use std::sync::Arc;

use crate::common::clock;
use anyhow::{Context, Result, ensure};
use jiff::Timestamp;
use liquidcan::{
    CanMessageId,
    payloads::{
        CanDataValue, FieldGetResPayload, FieldStatus, ParameterSetConfirmationPayload,
        ParameterSetStatus, TelemetryGroupUpdatePayload,
    },
};

use crate::events;
use crate::nodes::can_node::{CanNode, FieldInfo};
use crate::nodes::{ChangedBy, FieldKey, FieldUpdate, FieldUpdateSource};

use super::NodeManager;

impl NodeManager<'_> {
    pub fn handle_telemetry_group_update(
        &self,
        can_msg_id: CanMessageId,
        group_update: TelemetryGroupUpdatePayload,
    ) -> Result<()> {
        let timestamp = clock::now();

        let node_id = can_msg_id.sender_id();

        let node = self.can_nodes.get(&node_id).with_context(|| {
            format!(
                "received telemetry group update for node {} but it is not registered",
                node_id
            )
        })?;

        let group_id = group_update.group_id;

        let field_ids = node
            .telemetry_groups
            .get(&group_id)
            .map(|group| group.fields.clone())
            .with_context(|| {
                format!(
                    "received telemetry group update for node {} and group {} but the group is not defined",
                    node_id, group_id
                )
            })?;

        let field_infos = field_ids
            .iter()
            .map(|id| {
                node.telemetry_fields.get(id).with_context(|| {
                    format!(
                        "received telemetry group update for node {} and group {} but field {} is not defined",
                        node_id, group_id, id
                    )
                })
            })
            .collect::<Result<Vec<&FieldInfo>>>()?;

        let raw_values = group_update
            .values
            .unpack(field_infos.iter().map(|info| info.data_type))
            .collect::<Vec<_>>();

        for (&id, value) in field_ids.iter().zip(raw_values) {
            let value = value.with_context(|| {
                format!(
                    "failed to unpack value for node {} group {} field {}",
                    node_id, group_id, id
                )
            })?;
            self.apply_field_sample(
                &node,
                FieldKey {
                    node_id,
                    field_id: id,
                },
                timestamp,
                value,
                FieldUpdateSource::TelemetryUpdate,
                None,
            )?;
        }

        Ok(())
    }

    pub fn handle_field_get_res(
        &self,
        can_msg_id: CanMessageId,
        res: FieldGetResPayload,
    ) -> Result<()> {
        let timestamp = clock::now();

        let node_id = can_msg_id.sender_id();

        let node = self.can_nodes.get(&node_id).with_context(|| {
            format!(
                "received field get response for node {} but it is not registered",
                node_id
            )
        })?;

        let field_id = res.field_id;
        if res.field_status != FieldStatus::Ok {
            return Err(self.report_node_error(
                node_id,
                Some(field_id),
                format!(
                    "node could not return field {}: {:?}",
                    Self::describe_field(&node, field_id),
                    res.field_status
                ),
            ));
        }

        self.apply_field_sample(
            &node,
            FieldKey { node_id, field_id },
            timestamp,
            res.value,
            FieldUpdateSource::FieldGetRes,
            None,
        )
    }

    /// Handles a node's answer to a `ParameterSetReq`.
    ///
    /// On success, the confirmed value becomes the parameter's cached value. Otherwise,
    /// an error is reported.
    pub fn handle_parameter_set_confirmation(
        &self,
        can_msg_id: CanMessageId,
        confirmation: ParameterSetConfirmationPayload,
    ) -> Result<()> {
        let timestamp = clock::now();

        let node_id = can_msg_id.sender_id();

        let node = self.can_nodes.get(&node_id).with_context(|| {
            format!(
                "received parameter set confirmation for node {} but it is not registered",
                node_id
            )
        })?;

        let parameter_id = confirmation.parameter_id;
        // Cache the confirmed value, whether we requested it (ParameterSetStatus::Success),
        // or another node caused the change (ParameterSetStatus::NodeToNodeModification).
        let changed_by = match confirmation.status {
            ParameterSetStatus::Success => ChangedBy::FerroFlow,
            ParameterSetStatus::NodeToNodeModification => ChangedBy::Node,
            ParameterSetStatus::InvalidParameterID | ParameterSetStatus::ParameterLocked => {
                return Err(self.report_node_error(
                    node_id,
                    Some(parameter_id),
                    format!(
                        "node rejected setting parameter {}: {:?}",
                        Self::describe_field(&node, parameter_id),
                        confirmation.status
                    ),
                ));
            }
        };

        ensure!(
            node.parameter_fields.contains_key(&parameter_id),
            "received parameter set confirmation for node {} parameter {} but no parameter definition exists",
            node_id,
            parameter_id
        );

        self.apply_field_sample(
            &node,
            FieldKey {
                node_id,
                field_id: parameter_id,
            },
            timestamp,
            confirmation.value,
            FieldUpdateSource::ParameterSetConfirmation,
            Some(changed_by),
        )
    }

    /// Stores a new value of a registered field in the cache and emits a `FieldUpdated` event.
    ///
    /// This is the only place where field values enter the cache. `value` may still be undecoded
    /// bytes (as in field get responses and parameter confirmations); it is then decoded with the
    /// field's registered data type, so the cache never holds `CanDataValue::Raw`.
    fn apply_field_sample(
        &self,
        node: &CanNode,
        FieldKey { node_id, field_id }: FieldKey,
        timestamp: Timestamp,
        value: CanDataValue,
        source: FieldUpdateSource,
        changed_by: Option<ChangedBy>,
    ) -> Result<()> {
        let field = self
            .descriptor_from_node(node_id, node, field_id)
            .with_context(|| {
                format!(
                    "received a value for node {node_id} field {field_id} but no field definition exists"
                )
            })?;

        let value = if matches!(value, CanDataValue::Raw(_)) {
            value.convert_from_raw(field.data_type).with_context(|| {
                format!(
                    "failed to decode value for {} from {:?}",
                    field.qualified_raw_name(),
                    value
                )
            })?
        } else {
            value
        };

        node.values.insert(field_id, (timestamp, value.clone()));
        self.event_dispatcher
            .dispatch(events::Event::FieldUpdated(Arc::new(FieldUpdate {
                field,
                timestamp,
                value,
                source,
                changed_by,
            })));

        Ok(())
    }

    /// Describes a field for error messages: `node:field` if the field is registered, otherwise
    /// the node name and the field ID.
    fn describe_field(node: &CanNode, field_id: u8) -> String {
        let node_name = &node.registration_info.device_name;
        match node
            .telemetry_fields
            .get(&field_id)
            .or_else(|| node.parameter_fields.get(&field_id))
        {
            Some(field) => Self::raw_field_name_mapper(node_name, &field.name),
            None => format!("{node_name} field {field_id}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, time::Duration};

    use liquidcan::CanMessage;
    use liquidcan::payloads::{CanDataType, CanDataValue};

    use super::super::test_helpers::*;
    use super::*;
    use crate::events::{Event, EventDispatcher, EventKind};
    use crate::nodes::can_node::{CanNode, FieldInfo, RegistrationInfo, TelemetryGroupDefinition};
    use crate::nodes::mapping::Mapping;
    use crate::nodes::{FieldKey, FieldUpdateSource};

    #[test]
    fn failed_field_get_response_reports_error_and_keeps_cached_value() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(
            tx,
            vec![EventKind::FieldUpdated, EventKind::NodeError],
            "test-listener",
        );
        let manager = NodeManager::new(&dispatcher, test_mapping());
        insert_test_node(&manager);

        let error = manager
            .handle_can_message_from_node(
                message_from_node(5),
                CanMessage::FieldGetRes {
                    payload: FieldGetResPayload {
                        field_id: 10,
                        field_status: FieldStatus::NotFound,
                        value: CanDataValue::Raw(vec![0, 0]),
                    },
                },
            )
            .expect_err("a failed field get response should be an error");
        assert!(format!("{error:#}").contains("ECU:pressure_adc"));

        assert_eq!(
            manager.try_get_raw_value("ECU:pressure_adc").unwrap(),
            Some(CanDataValue::UInt16(198)),
            "the cached value must not change"
        );
        match rx.recv_timeout(Duration::from_millis(200)).unwrap() {
            Event::NodeError {
                node_id: 5,
                field_id: Some(10),
                message,
            } => assert!(message.contains("NotFound")),
            other => panic!("unexpected event: {other:?}"),
        }
        assert!(rx.try_recv().is_err(), "no field update should be emitted");
    }

    #[test]
    fn parameter_set_confirmation_updates_cached_value() {
        for (status, changed_by) in [
            (ParameterSetStatus::Success, ChangedBy::FerroFlow),
            (ParameterSetStatus::NodeToNodeModification, ChangedBy::Node),
        ] {
            let dispatcher = EventDispatcher::new();
            let (tx, rx) = mpsc::channel();
            dispatcher.subscribe(
                tx,
                vec![EventKind::FieldUpdated, EventKind::NodeError],
                "test-listener",
            );
            let manager = NodeManager::new(&dispatcher, test_mapping());
            insert_test_node(&manager);

            manager
                .handle_can_message_from_node(
                    message_from_node(5),
                    CanMessage::ParameterSetConfirmation {
                        payload: ParameterSetConfirmationPayload {
                            parameter_id: 20,
                            status,
                            value: CanDataValue::Raw(vec![42]),
                        },
                    },
                )
                .expect("confirmation should be handled");

            assert_eq!(
                manager.try_get_raw_value("ECU:valve_raw").unwrap(),
                Some(CanDataValue::UInt8(42))
            );
            match rx.recv_timeout(Duration::from_millis(200)).unwrap() {
                Event::FieldUpdated(update) => {
                    assert_eq!(update.source, FieldUpdateSource::ParameterSetConfirmation);
                    assert_eq!(update.changed_by, Some(changed_by));
                    assert_eq!(
                        update.field.key,
                        FieldKey {
                            node_id: 5,
                            field_id: 20,
                        }
                    );
                    assert_eq!(update.value, CanDataValue::UInt8(42));
                }
                other => panic!("unexpected event for {status:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn rejected_parameter_set_reports_error_and_keeps_cached_value() {
        for (status, parameter_id, field_description) in [
            (ParameterSetStatus::ParameterLocked, 20, "ECU:valve_raw"),
            (ParameterSetStatus::InvalidParameterID, 99, "ECU field 99"),
        ] {
            let dispatcher = EventDispatcher::new();
            let (tx, rx) = mpsc::channel();
            dispatcher.subscribe(
                tx,
                vec![EventKind::FieldUpdated, EventKind::NodeError],
                "test-listener",
            );
            let manager = NodeManager::new(&dispatcher, test_mapping());
            insert_test_node(&manager);

            manager
                .handle_can_message_from_node(
                    message_from_node(5),
                    CanMessage::ParameterSetConfirmation {
                        payload: ParameterSetConfirmationPayload {
                            parameter_id,
                            status,
                            value: CanDataValue::Raw(vec![42]),
                        },
                    },
                )
                .expect_err("a rejected write should be an error");

            assert_eq!(manager.try_get_raw_value("ECU:valve_raw").unwrap(), None);
            match rx.recv_timeout(Duration::from_millis(200)).unwrap() {
                Event::NodeError {
                    node_id: 5,
                    field_id,
                    message,
                } => {
                    assert_eq!(field_id, Some(parameter_id));
                    assert!(message.contains(field_description), "{message}");
                    assert!(message.contains(&format!("{status:?}")), "{message}");
                }
                other => panic!("unexpected event for {status:?}: {other:?}"),
            }
            assert!(rx.try_recv().is_err(), "no field update should be emitted");
        }
    }

    #[test]
    fn telemetry_group_update_with_multiple_fields_pairs_values_correctly() {
        use liquidcan::payloads::PackedCanDataValues;

        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::FieldUpdated], "test-field-updated");

        let manager = NodeManager::new(&dispatcher, Mapping::default());
        insert_two_field_test_node(&manager);

        let values = PackedCanDataValues::<62>::try_from(&[
            CanDataValue::UInt16(0x1234),
            CanDataValue::UInt32(0x89ABCDEF),
        ] as &[CanDataValue])
        .expect("values should pack");

        let payload = TelemetryGroupUpdatePayload {
            group_id: 1,
            values,
        };
        let msg_id = CanMessageId::new()
            .with_sender_id(5)
            .with_receiver_id(liquidcan::NODE_ID_SERVER);

        manager
            .handle_telemetry_group_update(msg_id, payload)
            .expect("update should succeed");

        let node = manager.can_nodes.get(&5).unwrap();
        assert_eq!(
            node.values.get(&10).unwrap().value().1,
            CanDataValue::UInt16(0x1234)
        );
        assert_eq!(
            node.values.get(&11).unwrap().value().1,
            CanDataValue::UInt32(0x89ABCDEF)
        );

        // Two update events with correct field ids and names.
        let evt1 = rx.recv_timeout(Duration::from_millis(200)).unwrap();
        let evt2 = rx.recv_timeout(Duration::from_millis(200)).unwrap();

        let mut updates = vec![];
        for evt in [evt1, evt2] {
            match evt {
                Event::FieldUpdated(update) => updates.push(update),
                other => panic!("unexpected event: {other:?}"),
            }
        }
        updates.sort_by_key(|update| update.field.key.field_id);

        assert_eq!(updates[0].field.key.node_id, 5);
        assert_eq!(updates[0].field.key.field_id, 10);
        assert_eq!(updates[0].field.raw_field_name, "a");
        assert_eq!(updates[0].value, CanDataValue::UInt16(0x1234));
        assert_eq!(updates[0].source, FieldUpdateSource::TelemetryUpdate);

        assert_eq!(updates[1].field.key.node_id, 5);
        assert_eq!(updates[1].field.key.field_id, 11);
        assert_eq!(updates[1].field.raw_field_name, "b");
        assert_eq!(updates[1].value, CanDataValue::UInt32(0x89ABCDEF));
    }

    #[test]
    fn telemetry_group_update_unpacked_value_error_mentions_node_group_field() {
        use liquidcan::payloads::PackedCanDataValues;

        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        insert_two_field_test_node(&manager);

        // Only pack one value, but the group expects two (UInt16 + UInt32).
        let values =
            PackedCanDataValues::<62>::try_from(&[CanDataValue::UInt16(0x1234)] as &[CanDataValue])
                .expect("values should pack");

        let payload = TelemetryGroupUpdatePayload {
            group_id: 1,
            values,
        };
        let msg_id = CanMessageId::new()
            .with_sender_id(5)
            .with_receiver_id(liquidcan::NODE_ID_SERVER);

        let err = manager
            .handle_telemetry_group_update(msg_id, payload)
            .expect_err("unpack should fail");

        assert!(format!("{err:#}").contains("failed to unpack value for node 5 group 1 field 11"));
    }

    fn insert_two_field_test_node(manager: &NodeManager<'_>) {
        let mut node = CanNode::new(RegistrationInfo {
            telemetry_count: 2,
            parameter_count: 0,
            firmware_hash: 0,
            protocol_hash: 0,
            device_name: "ECU".to_string(),
        });

        node.telemetry_fields.insert(
            10,
            FieldInfo {
                data_type: CanDataType::UInt16,
                name: "a".to_string(),
            },
        );
        node.telemetry_fields.insert(
            11,
            FieldInfo {
                data_type: CanDataType::UInt32,
                name: "b".to_string(),
            },
        );

        node.telemetry_groups.insert(
            1,
            TelemetryGroupDefinition {
                fields: vec![10, 11],
            },
        );

        manager.can_nodes.insert(5, node);
    }
}
