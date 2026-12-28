//! Node registration: announcements, field and group definitions, rejection and removal.

use std::time::{Duration, Instant};

use anyhow::anyhow;
use anyhow::{Context, Result, bail};
use liquidcan::{
    CanMessage, CanMessageId,
    payloads::{FieldRegistrationPayload, NodeInfoResPayload, TelemetryGroupDefinitionPayload},
};

use crate::events;
use crate::nodes::FieldKey;
use crate::nodes::can_node::{CanNode, FieldInfo, RegistrationInfo, TelemetryGroupDefinition};

use super::NodeManager;

/// How often FerroFlow asks a node it doesn't know to register, at most.
const REGISTRATION_REQUEST_INTERVAL: Duration = Duration::from_secs(5);

/// Whether `node_id` can belong to a client node; LiquidCAN reserves the others.
pub(super) fn is_client_node_id(node_id: u8) -> bool {
    !matches!(
        node_id,
        liquidcan::NODE_ID_INVALID | liquidcan::NODE_ID_SERVER | liquidcan::NODE_ID_BROADCAST
    )
}

impl NodeManager<'_> {
    pub fn start_node_registration(&self) {
        self.event_dispatcher
            .dispatch(events::Event::SendCanMessage {
                receiver_node_id: liquidcan::NODE_ID_BROADCAST,
                message: CanMessage::NodeInfoReq,
            });
    }

    pub fn handle_node_info_announcement(
        &self,
        can_msg_id: CanMessageId,
        node_info_res: NodeInfoResPayload,
    ) -> Result<()> {
        let node_id = can_msg_id.sender_id();
        let device_name: String = node_info_res.device_name.into();

        if device_name.trim().is_empty() {
            let message = format!("rejected node {node_id}: its name is empty");
            return Err(self.reject_node(node_id, message));
        }

        if device_name.contains(':') {
            let message = format!(
                "rejected node {node_id} named '{device_name}': node names must not contain ':'"
            );
            return Err(self.reject_node(node_id, message));
        }

        // Raw names (`node:field`) are only unique if node names are. A node that reports the same name as another node is rejected.
        if let Some(other_id) = self.node_id_using_name(&device_name, node_id)? {
            let message = format!(
                "rejected node {node_id}: the name '{device_name}' is already used by node \
                 {other_id}"
            );
            return Err(self.reject_node(node_id, message));
        }

        let registration_info = RegistrationInfo {
            telemetry_count: node_info_res.tel_count,
            parameter_count: node_info_res.par_count,
            firmware_hash: node_info_res.firmware_hash,
            protocol_hash: node_info_res.liquid_hash,
            device_name,
        };

        let node = CanNode::new(registration_info);

        // Replaces an earlier registration of this node, finished or not. The node may have
        // changed since, so its new messages must not be decoded with the old definitions.
        self.forget_registration(node_id);

        if node.node_registration_complete() {
            self.complete_node_registration(node_id, node);
        } else {
            self.registering_nodes
                .lock()
                .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?
                .insert(node_id, node);
        }

        Ok(())
    }

    pub fn handle_field_registration(
        &self,
        can_msg_id: CanMessageId,
        field_registration: FieldRegistrationPayload,
        is_telemetry: bool,
    ) -> Result<()> {
        let node_id = can_msg_id.sender_id();
        let field_info = FieldInfo {
            name: field_registration.field_name.into(),
            data_type: field_registration.field_type,
        };

        let mut registering_nodes = self
            .registering_nodes
            .lock()
            .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?;

        if let Some(node) = registering_nodes.get_mut(&node_id) {
            let id = field_registration.field_id;
            if let Some(problem) =
                Self::invalid_field_name(node, id, &field_info.name, is_telemetry)
            {
                // The field is not added, so the node won't finish registering.
                return Err(self.report_node_error(
                    node_id,
                    Some(id),
                    format!(
                        "rejected field {id} of node {}: {problem}; the node will not finish registering",
                        node.registration_info.device_name
                    ),
                ));
            }

            if is_telemetry {
                node.telemetry_fields.insert(id, field_info);
            } else {
                node.parameter_fields.insert(id, field_info);
            }

            if node.node_registration_complete() {
                let completed_node = registering_nodes.remove(&node_id).with_context(|| {
                    format!(
                        "node {} completed registration but was missing from the registering set",
                        node_id
                    )
                })?;
                self.complete_node_registration(node_id, completed_node);
            }
            Ok(())
        } else {
            bail!(
                "Received field registration for node {} but it is not currently registering",
                node_id
            );
        }
    }

    pub fn handle_telemetry_group_definition(
        &self,
        can_msg_id: CanMessageId,
        group_definition: TelemetryGroupDefinitionPayload,
    ) -> Result<()> {
        let node_id = can_msg_id.sender_id();

        let mut registering_nodes = self
            .registering_nodes
            .lock()
            .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?;

        if let Some(node) = registering_nodes.get_mut(&node_id) {
            let fields: &[u8] = (&group_definition.field_ids).into();
            let group = TelemetryGroupDefinition {
                fields: fields.into(),
            };
            node.telemetry_groups
                .insert(group_definition.group_id, group);

            if node.node_registration_complete() {
                let completed_node = registering_nodes.remove(&node_id).with_context(|| {
                    format!(
                        "node {} completed registration but was missing from the registering set",
                        node_id
                    )
                })?;

                self.complete_node_registration(node_id, completed_node);
            }

            Ok(())
        } else {
            bail!(
                "Received telemetry group definition for node {} but it is not registered",
                node_id
            );
        }
    }

    /// Makes a fully registered node available and asks it for the values of all its parameters.
    ///
    /// Nodes only send telemetry on their own, so without this FerroFlow wouldn't know a parameter's
    /// value until someone requested or changed it.
    fn complete_node_registration(&self, node_id: u8, node: CanNode) {
        let mut parameter_ids: Vec<u8> = node.parameter_fields.keys().copied().collect();
        parameter_ids.sort_unstable();

        self.can_nodes.insert(node_id, node);
        self.event_dispatcher
            .dispatch(events::Event::NodeListUpdated);

        for field_id in parameter_ids {
            self.request_field_value(FieldKey { node_id, field_id });
        }
    }

    /// Rejects a node's registration: forgets any (partial) registration of it and reports
    /// `message`.
    fn reject_node(&self, node_id: u8, message: String) -> anyhow::Error {
        self.forget_registration(node_id);
        self.report_node_error(node_id, None, message)
    }

    /// Removes a node's registration, finished or not.
    fn forget_registration(&self, node_id: u8) {
        if let Ok(mut registering_nodes) = self.registering_nodes.lock() {
            registering_nodes.remove(&node_id);
        }
        if self.can_nodes.remove(&node_id).is_some() {
            self.event_dispatcher
                .dispatch(events::Event::NodeListUpdated);
        }
    }

    /// Removes a node with at least `max_unanswered` unanswered heartbeat requests and tells the
    /// webserver.
    ///
    /// Returns whether the node was removed.
    pub(in crate::nodes) fn remove_unresponsive_node(
        &self,
        node_id: u8,
        max_unanswered: u32,
    ) -> bool {
        let mut unanswered = 0;

        // Check the number of unanswered heartbeats in DashMap::remove_if,
        // so we avoid a race where e.g. the node answered a heartbeat in the meantime.
        let Some((_, node)) = self.can_nodes.remove_if(&node_id, |_, node| {
            unanswered = node.unanswered_heartbeats();
            unanswered >= max_unanswered
        }) else {
            return false;
        };

        let message = format!(
            "removed node {node_id} ({}): {unanswered} heartbeat requests went unanswered",
            node.registration_info.device_name
        );
        eprintln!("{message}");
        self.event_dispatcher
            .dispatch(events::Event::NodeListUpdated);
        self.event_dispatcher.dispatch(events::Event::NodeError {
            node_id,
            field_id: None,
            message,
        });
        true
    }

    pub(super) fn is_registered_or_registering(&self, node_id: u8) -> Result<bool> {
        Ok(self.can_nodes.contains_key(&node_id)
            || self
                .registering_nodes
                .lock()
                .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?
                .contains_key(&node_id))
    }

    /// Asks a node to announce itself, at most once per `REGISTRATION_REQUEST_INTERVAL`, since an
    /// unregistered node keeps sending (e.g. telemetry) until it does.
    pub(super) fn request_registration(&self, node_id: u8, now: Instant) -> Result<()> {
        let mut last_requests = self
            .registration_requests
            .lock()
            .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?;
        if let Some(last_request) = last_requests.get(&node_id)
            && now.duration_since(*last_request) < REGISTRATION_REQUEST_INTERVAL
        {
            return Ok(());
        }
        last_requests.insert(node_id, now);
        drop(last_requests);

        eprintln!(
            "received a message from node {node_id}, which is not registered; asking it to register"
        );
        self.event_dispatcher
            .dispatch(events::Event::SendCanMessage {
                receiver_node_id: node_id,
                message: CanMessage::NodeInfoReq,
            });
        Ok(())
    }

    /// Returns the ID of another node, registered or still registering, that uses `name`.
    fn node_id_using_name(&self, name: &str, except_node_id: u8) -> Result<Option<u8>> {
        let registered = self
            .can_nodes
            .iter()
            .find(|node| {
                *node.key() != except_node_id && node.registration_info.device_name == name
            })
            .map(|node| *node.key());
        if registered.is_some() {
            return Ok(registered);
        }

        let registering_nodes = self
            .registering_nodes
            .lock()
            .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?;
        Ok(registering_nodes
            .iter()
            .find(|&(&id, node)| id != except_node_id && node.registration_info.device_name == name)
            .map(|(&id, _)| id))
    }

    /// Checks a field name before registering it. Raw names have the form `node:field`, so field
    /// names must not be empty or contain `:` and must be unique within the node, across telemetry
    /// and parameters. Registering the same field again (same ID and kind) is allowed.
    fn invalid_field_name(
        node: &CanNode,
        field_id: u8,
        name: &str,
        is_telemetry: bool,
    ) -> Option<String> {
        if name.trim().is_empty() {
            return Some("the field name is empty".to_owned());
        }

        if name.contains(':') {
            return Some(format!("field name '{name}' contains ':'"));
        }

        let same_kind_fields = if is_telemetry {
            &node.telemetry_fields
        } else {
            &node.parameter_fields
        };
        let other_kind_fields = if is_telemetry {
            &node.parameter_fields
        } else {
            &node.telemetry_fields
        };
        let duplicate = same_kind_fields
            .iter()
            .find(|&(&id, field)| id != field_id && field.name == name)
            .or_else(|| {
                other_kind_fields
                    .iter()
                    .find(|(_, field)| field.name == name)
            });

        duplicate.map(|(&other_id, _)| {
            format!("field name '{name}' is already used by field {other_id}")
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, time::Duration};

    use liquidcan::payloads::{CanDataType, CanDataValue, FieldGetResPayload, FieldStatus};

    use super::super::test_helpers::*;
    use super::*;
    use crate::events::{Event, EventDispatcher, EventKind};

    use crate::nodes::mapping::Mapping;

    #[test]
    fn registration_rejects_empty_node_names_and_colons() {
        for (name, expected) in [
            ("EC:U", "must not contain ':'"),
            ("", "name is empty"),
            (" ", "name is empty"),
        ] {
            let dispatcher = EventDispatcher::new();
            let (tx, rx) = mpsc::channel();
            dispatcher.subscribe(tx, vec![EventKind::NodeError], "test-listener");
            let manager = NodeManager::new(&dispatcher, Mapping::default());

            let error =
                announce_node(&manager, 5, name, 1, 0).expect_err("the node should be rejected");
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(200)).unwrap(),
                Event::NodeError {
                    node_id: 5,
                    field_id: None,
                    ..
                }
            ));

            assert!(
                register_field(&manager, 5, 10, "pressure", true).is_err(),
                "the rejected node must not be registering"
            );
            assert!(manager.get_nodes().is_empty());
        }
    }

    #[test]
    fn registration_rejects_a_name_used_by_another_node() {
        for holder_is_registered in [true, false] {
            let dispatcher = EventDispatcher::new();
            let (tx, rx) = mpsc::channel();
            dispatcher.subscribe(tx, vec![EventKind::NodeError], "test-listener");
            let manager = NodeManager::new(&dispatcher, Mapping::default());
            // Without fields, node 5 finishes registering right away; with one, it is still
            // registering.
            let telemetry_count = if holder_is_registered { 0 } else { 1 };
            announce_node(&manager, 5, "ECU", telemetry_count, 0).unwrap();

            let error = announce_node(&manager, 6, "ECU", 0, 0)
                .expect_err("a name used by another node should be rejected");
            assert!(
                format!("{error:#}").contains("already used by node 5"),
                "{error:#}"
            );
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(200)).unwrap(),
                Event::NodeError {
                    node_id: 6,
                    field_id: None,
                    ..
                }
            ));
            assert!(manager.get_nodes().get(&6).is_none());
        }
    }

    #[test]
    fn same_node_announcing_its_name_again_is_not_a_duplicate() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        // Registers node 5 as "ECU" with fields and a cached value.
        insert_test_node(&manager);
        assert!(manager.get_raw_value("ECU:pressure_adc").is_some());

        announce_node(&manager, 5, "ECU", 0, 0).expect("a node may register again");
        assert_eq!(manager.get_nodes().len(), 1);

        // The new registration replaces the old one, including its fields and cached values.
        let node = manager.get_nodes().get(&5).unwrap();
        assert!(node.telemetry_fields.is_empty());
        assert!(node.parameter_fields.is_empty());
        assert!(node.values.is_empty());
    }

    #[test]
    fn announcement_invalidates_the_old_registration_immediately() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        insert_test_node(&manager);
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::NodeListUpdated], "test-listener");

        // The node still has to send the definition of its telemetry field.
        announce_node(&manager, 5, "ECU", 1, 0).unwrap();

        assert!(manager.get_nodes().get(&5).is_none());
        assert!(manager.get_raw_value("ECU:pressure_adc").is_none());
        assert!(matches!(rx.try_recv(), Ok(Event::NodeListUpdated)));
    }

    #[test]
    fn rejected_node_can_register_once_the_name_is_free() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        announce_node(&manager, 5, "ECU", 0, 0).unwrap();
        announce_node(&manager, 6, "ECU", 0, 0).unwrap_err();

        // With a threshold of 0, any node counts as unresponsive.
        assert!(manager.remove_unresponsive_node(5, 0));

        announce_node(&manager, 6, "ECU", 0, 0).expect("the name is free now");
        assert!(manager.get_nodes().get(&6).is_some());
    }

    fn field_get_response() -> CanMessage {
        CanMessage::FieldGetRes {
            payload: FieldGetResPayload {
                field_id: 1,
                field_status: FieldStatus::Ok,
                value: CanDataValue::Raw(vec![1]),
            },
        }
    }

    fn received_registration_requests(rx: &mpsc::Receiver<Event>) -> Vec<u8> {
        let mut node_ids = Vec::new();
        while let Ok(event) = rx.recv_timeout(Duration::from_millis(50)) {
            if let Event::SendCanMessage {
                receiver_node_id,
                message: CanMessage::NodeInfoReq,
            } = event
            {
                node_ids.push(receiver_node_id);
            }
        }
        node_ids
    }

    #[test]
    fn unknown_node_is_asked_to_register() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-listener");
        let manager = NodeManager::new(&dispatcher, Mapping::default());

        for _ in 0..3 {
            manager
                .handle_can_message_from_node(message_from_node(7), field_get_response())
                .expect("messages from unknown nodes are not errors");
        }

        assert_eq!(
            received_registration_requests(&rx),
            vec![7],
            "a burst of messages leads to a single request"
        );
    }

    #[test]
    fn registration_requests_are_rate_limited_per_node() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-listener");
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        let start = Instant::now();

        manager.request_registration(7, start).unwrap();
        manager
            .request_registration(7, start + Duration::from_secs(1))
            .unwrap();
        manager
            .request_registration(8, start + Duration::from_secs(1))
            .unwrap();
        manager
            .request_registration(7, start + REGISTRATION_REQUEST_INTERVAL)
            .unwrap();

        assert_eq!(received_registration_requests(&rx), vec![7, 8, 7]);
    }

    #[test]
    fn removed_node_that_is_still_running_registers_again() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        announce_node(&manager, 5, "ECU", 0, 0).unwrap();
        // With a threshold of 0, any node counts as unresponsive.
        assert!(manager.remove_unresponsive_node(5, 0));
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-listener");

        // The node keeps sending, not knowing it was removed.
        manager
            .handle_can_message_from_node(message_from_node(5), field_get_response())
            .unwrap();
        assert_eq!(received_registration_requests(&rx), vec![5]);

        announce_node(&manager, 5, "ECU", 0, 0).unwrap();
        assert!(manager.get_nodes().get(&5).is_some());
    }

    #[test]
    fn registering_and_reserved_senders_are_not_asked_to_register() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-listener");
        let manager = NodeManager::new(&dispatcher, Mapping::default());

        // A node in the middle of registering is not unknown.
        announce_node(&manager, 5, "ECU", 1, 0).unwrap();
        manager
            .handle_can_message_from_node(
                message_from_node(5),
                CanMessage::TelemetryValueRegistration {
                    payload: FieldRegistrationPayload {
                        field_id: 1,
                        field_type: CanDataType::UInt8,
                        field_name: liquidcan::payloads::CanString::<61>::try_from("x").unwrap(),
                    },
                },
            )
            .expect("field registration should be handled");

        // IDs reserved by LiquidCAN never belong to client nodes.
        manager
            .handle_can_message_from_node(
                message_from_node(liquidcan::NODE_ID_SERVER),
                field_get_response(),
            )
            .expect_err("a message from the server ID is handled as before");

        assert_eq!(received_registration_requests(&rx), Vec::<u8>::new());
    }

    #[test]
    fn rejected_node_is_asked_to_register_again() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        announce_node(&manager, 5, "ECU", 0, 0).unwrap();
        announce_node(&manager, 6, "ECU", 0, 0).unwrap_err();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "test-listener");

        // The rejected node keeps sending, so it is treated like any node FerroFlow doesn't know.
        manager
            .handle_can_message_from_node(message_from_node(6), field_get_response())
            .unwrap();
        assert_eq!(received_registration_requests(&rx), vec![6]);
    }

    #[test]
    fn registered_node_announcing_a_taken_name_is_removed() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        announce_node(&manager, 5, "A", 0, 0).unwrap();
        announce_node(&manager, 6, "B", 0, 0).unwrap();

        announce_node(&manager, 5, "B", 0, 0).expect_err("'B' is taken by node 6");

        // Node 5 gave up its old identity, so it must not stay registered as "A".
        assert!(manager.get_nodes().get(&5).is_none());
        assert!(manager.get_nodes().get(&6).is_some());
    }

    #[test]
    fn registration_rejects_invalid_or_duplicate_field_names() {
        for (name, is_telemetry, expected) in [
            ("", false, "name is empty"),
            (" ", true, "name is empty"),
            ("a:b", false, "contains ':'"),
            // A parameter with the same name as a telemetry field.
            ("valve", false, "already used by field 10"),
            // Two telemetry fields with the same name.
            ("valve", true, "already used by field 10"),
        ] {
            let dispatcher = EventDispatcher::new();
            let (tx, rx) = mpsc::channel();
            dispatcher.subscribe(tx, vec![EventKind::NodeError], "test-listener");
            let manager = NodeManager::new(&dispatcher, Mapping::default());
            announce_node(&manager, 5, "ECU", 2, 1).unwrap();
            register_field(&manager, 5, 10, "valve", true).unwrap();

            let error = register_field(&manager, 5, 11, name, is_telemetry)
                .expect_err("the field should be rejected");
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(200)).unwrap(),
                Event::NodeError {
                    node_id: 5,
                    field_id: Some(11),
                    ..
                }
            ));
        }
    }

    #[test]
    fn completed_registration_requests_all_parameter_values() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(
            tx,
            vec![EventKind::SendCanMessage, EventKind::NodeListUpdated],
            "test-listener",
        );
        let manager = NodeManager::new(&dispatcher, Mapping::default());

        announce_node(&manager, 5, "ECU", 1, 2).unwrap();
        register_field(&manager, 5, 21, "valve_b", false).unwrap();
        register_field(&manager, 5, 20, "valve_a", false).unwrap();
        register_field(&manager, 5, 10, "pressure", true).unwrap();
        assert!(
            rx.try_recv().is_err(),
            "nothing should be requested before registration completes"
        );

        let field_ids: &[u8] = &[10];
        manager
            .handle_telemetry_group_definition(
                message_from_node(5),
                TelemetryGroupDefinitionPayload {
                    group_id: 1,
                    field_ids: field_ids.try_into().unwrap(),
                },
            )
            .unwrap();

        let mut events = Vec::new();
        while let Ok(event) = rx.recv_timeout(Duration::from_millis(200)) {
            events.push(event);
        }
        assert!(matches!(events[0], Event::NodeListUpdated));
        let requested: Vec<(u8, u8)> = events[1..]
            .iter()
            .map(|event| match event {
                Event::SendCanMessage {
                    receiver_node_id,
                    message: CanMessage::FieldGetReq { payload },
                } => (*receiver_node_id, payload.field_id),
                other => panic!("unexpected event: {other:?}"),
            })
            .collect();
        assert_eq!(
            requested,
            vec![(5, 20), (5, 21)],
            "only parameters are requested"
        );
    }

    #[test]
    fn registering_the_same_field_again_is_allowed() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        announce_node(&manager, 5, "ECU", 1, 0).unwrap();

        register_field(&manager, 5, 10, "valve", true).unwrap();
        register_field(&manager, 5, 10, "valve", true)
            .expect("registering the same field again is not a duplicate");

        let field_ids: &[u8] = &[10];
        manager
            .handle_telemetry_group_definition(
                message_from_node(5),
                TelemetryGroupDefinitionPayload {
                    group_id: 1,
                    field_ids: field_ids.try_into().unwrap(),
                },
            )
            .unwrap();
        assert_eq!(
            manager.get_nodes().len(),
            1,
            "the node should be registered"
        );
    }

    fn announce_node(
        manager: &NodeManager<'_>,
        node_id: u8,
        name: &str,
        telemetry_count: u8,
        parameter_count: u8,
    ) -> Result<()> {
        manager.handle_node_info_announcement(
            message_from_node(node_id),
            NodeInfoResPayload {
                tel_count: telemetry_count,
                par_count: parameter_count,
                firmware_hash: 0,
                liquid_hash: 0,
                device_name: liquidcan::payloads::CanString::<53>::try_from(name).unwrap(),
            },
        )
    }

    fn register_field(
        manager: &NodeManager<'_>,
        node_id: u8,
        field_id: u8,
        name: &str,
        is_telemetry: bool,
    ) -> Result<()> {
        manager.handle_field_registration(
            message_from_node(node_id),
            FieldRegistrationPayload {
                field_id,
                field_type: CanDataType::UInt8,
                field_name: liquidcan::payloads::CanString::<61>::try_from(name).unwrap(),
            },
            is_telemetry,
        )
    }
}
