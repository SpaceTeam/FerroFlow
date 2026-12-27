mod command;
mod snapshots;

mod field_resolution;

pub use snapshots::{FieldValueSnapshot, NodeSnapshot, NodeValuesSnapshot};

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::anyhow;
use anyhow::{Context, Result, bail, ensure};
use common::clock;
use dashmap::DashMap;
use jiff::Timestamp;
use liquidcan::{
    CanMessage, CanMessageId,
    payloads::{
        CanDataValue, FieldGetResPayload, FieldRegistrationPayload, FieldStatus,
        NodeInfoResPayload, ParameterSetConfirmationPayload, ParameterSetStatus,
        TelemetryGroupDefinitionPayload, TelemetryGroupUpdatePayload,
    },
};

use super::can_node::{CanNode, FieldInfo, RegistrationInfo, TelemetryGroupDefinition};
use crate::nodes::heartbeat;
use crate::nodes::mapping::{LogicalValue, MappedValue, Mapping, can_data_value_to_f64};
use crate::nodes::{FieldKey, FieldSelector, FieldUpdate, FieldUpdateSource};
use crate::{common, events};

/// How often FerroFlow asks a node it doesn't know to register, at most.
const REGISTRATION_REQUEST_INTERVAL: Duration = Duration::from_secs(5);

/// Whether `node_id` can belong to a client node; LiquidCAN reserves the others.
fn is_client_node_id(node_id: u8) -> bool {
    !matches!(
        node_id,
        liquidcan::NODE_ID_INVALID | liquidcan::NODE_ID_SERVER | liquidcan::NODE_ID_BROADCAST
    )
}

/// Manages the CAN nodes connected to FerroFlow.
///
/// By convention, methods taking a `field_name` argument expect either
/// - a name as defined in the mapping file
/// - a raw name in the format `node_name:raw_field_name`
pub struct NodeManager<'a> {
    mapping: Mapping,
    can_nodes: DashMap<u8, CanNode>,

    // Nodes that did not yet receive all their field registrations.
    registering_nodes: Mutex<HashMap<u8, CanNode>>,
    /// When FerroFlow last asked a node it didn't know to register, to limit how often it asks.
    registration_requests: Mutex<HashMap<u8, Instant>>,
    event_dispatcher: &'a events::EventDispatcher,
}

impl<'a> NodeManager<'a> {
    pub fn new(event_dispatcher: &'a events::EventDispatcher, mapping: Mapping) -> Self {
        Self {
            mapping,
            can_nodes: DashMap::new(),
            registering_nodes: Mutex::new(HashMap::new()),
            registration_requests: Mutex::new(HashMap::new()),
            event_dispatcher,
        }
    }

    pub fn start_node_registration(&self) {
        self.event_dispatcher
            .dispatch(events::Event::SendCanMessage {
                receiver_node_id: liquidcan::NODE_ID_BROADCAST,
                message: CanMessage::NodeInfoReq,
            });
    }

    pub fn handle_can_message_from_node(
        &self,
        message_id: CanMessageId,
        message: CanMessage,
    ) -> Result<()> {
        let node_id = message_id.sender_id();
        if !matches!(message, CanMessage::NodeInfoAnnouncement { .. }) {
            // A node FerroFlow doesn't know: e.g. one that was removed for missing heartbeats
            // while it was still running, one whose announcement was missed, or one that was
            // rejected. It doesn't know it isn't registered, so ask it to register. A rejected
            // node is then rejected (and reported) again until the conflict is fixed.
            if is_client_node_id(node_id) && !self.is_registered_or_registering(node_id)? {
                self.request_registration(node_id, Instant::now())?;
                return Ok(());
            }
        }

        match message {
            CanMessage::NodeInfoAnnouncement { payload } => {
                self.handle_node_info_announcement(message_id, payload)
            }
            CanMessage::TelemetryValueRegistration { payload } => {
                self.handle_field_registration(message_id, payload, true)
            }
            CanMessage::ParameterRegistration { payload } => {
                self.handle_field_registration(message_id, payload, false)
            }
            CanMessage::TelemetryGroupDefinition { payload } => {
                self.handle_telemetry_group_definition(message_id, payload)
            }
            CanMessage::TelemetryGroupUpdate { payload } => {
                self.handle_telemetry_group_update(message_id, payload)
            }
            CanMessage::FieldGetRes { payload } => self.handle_field_get_res(message_id, payload),
            CanMessage::ParameterSetConfirmation { payload } => {
                self.handle_parameter_set_confirmation(message_id, payload)
            }
            CanMessage::HeartbeatRes { payload } => {
                heartbeat::handle_heartbeat_res(self, message_id, payload)
            }
            _ => bail!(
                "received unsupported CAN message from node {}: {:?}",
                message_id.sender_id(),
                message
            ),
        }
    }

    pub fn handle_node_info_announcement(
        &self,
        can_msg_id: CanMessageId,
        node_info_res: NodeInfoResPayload,
    ) -> Result<()> {
        let node_id = can_msg_id.sender_id();
        let device_name: String = node_info_res.device_name.into();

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
                node_id,
                &node,
                id,
                timestamp,
                value,
                FieldUpdateSource::TelemetryUpdate,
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
            node_id,
            &node,
            field_id,
            timestamp,
            res.value,
            FieldUpdateSource::FieldGetRes,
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
        match confirmation.status {
            // Cache the confirmed value, whether we requested it (ParameterSetStatus::Success),
            // or another node caused the change (ParameterSetStatus::NodeToNodeModification).
            ParameterSetStatus::Success | ParameterSetStatus::NodeToNodeModification => {}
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
        }

        ensure!(
            node.parameter_fields.contains_key(&parameter_id),
            "received parameter set confirmation for node {} parameter {} but no parameter definition exists",
            node_id,
            parameter_id
        );

        self.apply_field_sample(
            node_id,
            &node,
            parameter_id,
            timestamp,
            confirmation.value,
            FieldUpdateSource::ParameterSetConfirmation,
        )
    }

    /// Stores a new value of a registered field in the cache and emits a `FieldUpdated` event.
    ///
    /// This is the only place where field values enter the cache. `value` may still be undecoded
    /// bytes (as in field get responses and parameter confirmations); it is then decoded with the
    /// field's registered data type, so the cache never holds `CanDataValue::Raw`.
    fn apply_field_sample(
        &self,
        node_id: u8,
        node: &CanNode,
        field_id: u8,
        timestamp: Timestamp,
        value: CanDataValue,
        source: FieldUpdateSource,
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
            })));

        Ok(())
    }

    /// Checks a field name before registering it. Raw names have the form `node:field`, so field
    /// names must not contain `:` and must be unique within the node, across telemetry and
    /// parameters. Registering the same field again (same ID and kind) is allowed.
    fn invalid_field_name(
        node: &CanNode,
        field_id: u8,
        name: &str,
        is_telemetry: bool,
    ) -> Option<String> {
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

    /// Reports a problem with a node to the webserver and returns it as an error, so the CAN
    /// message handler also logs it to the console.
    pub(super) fn report_node_error(
        &self,
        node_id: u8,
        field_id: Option<u8>,
        message: String,
    ) -> anyhow::Error {
        self.event_dispatcher.dispatch(events::Event::NodeError {
            node_id,
            field_id,
            message: message.clone(),
        });
        anyhow!(message)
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

    /// Removes a node with at least `max_unanswered` unanswered heartbeat requests and tells the
    /// webserver.
    ///
    /// Returns whether the node was removed.
    pub(super) fn remove_unresponsive_node(&self, node_id: u8, max_unanswered: u32) -> bool {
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

    fn is_registered_or_registering(&self, node_id: u8) -> Result<bool> {
        Ok(self.can_nodes.contains_key(&node_id)
            || self
                .registering_nodes
                .lock()
                .map_err(|e| anyhow!("Mutex was poisoned: {}", e))?
                .contains_key(&node_id))
    }

    /// Asks a node to announce itself, at most once per `REGISTRATION_REQUEST_INTERVAL`, since an
    /// unregistered node keeps sending (e.g. telemetry) until it does.
    fn request_registration(&self, node_id: u8, now: Instant) -> Result<()> {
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

    pub fn get_nodes(&self) -> &DashMap<u8, CanNode> {
        &self.can_nodes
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
    use std::{sync::mpsc, time::Duration};

    use crate::common::clock;
    use liquidcan::payloads::{CanDataType, CanDataValue, ParameterSetReqPayload};
    use serde_json::json;
    use toml::Value;

    use crate::events::{Event, EventDispatcher, EventKind};

    use super::*;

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
        assert_eq!(logical.value, Value::String("High".to_string()));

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

    #[test]
    fn registration_rejects_node_names_with_colons() {
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::NodeError], "test-listener");
        let manager = NodeManager::new(&dispatcher, Mapping::default());

        let error = announce_node(&manager, 5, "EC:U", 1, 0)
            .expect_err("node names with ':' should be rejected");
        assert!(format!("{error:#}").contains("must not contain ':'"));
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
    fn registration_rejects_field_names_with_colons_or_duplicates() {
        for (name, is_telemetry, expected) in [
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
        for status in [
            ParameterSetStatus::Success,
            ParameterSetStatus::NodeToNodeModification,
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

    fn test_mapping() -> Mapping {
        Mapping::parse_mapping(
            r##"
[[mapping.ECU]]
name = "tank_pressure"
type = "telemetry"
raw_field = "pressure_adc"
value = { slope = 0.5, offset = 1.0, unit = "bar" }

[[mapping.ECU.logical]]
range = { min = 100 }
value = "High"

[[mapping.ECU.logical]]
range = { max = 100 }
value = "Normal"

[[mapping.ECU]]
name = "valve_opening"
type = "parameter"
raw_field = "valve_raw"
value = { slope = 0.5, offset = 10.0, unit = "%" }

[[mapping.ECU]]
name = "tank_temp"
type = "telemetry"
raw_field = "temp_adc"
value = { slope = 0.5, offset = 10.0, unit = "%" }
"##,
        )
        .expect("mapping should parse")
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

    fn message_from_node(node_id: u8) -> CanMessageId {
        CanMessageId::new()
            .with_sender_id(node_id)
            .with_receiver_id(liquidcan::NODE_ID_SERVER)
    }

    fn field_selector(name: &str) -> FieldSelector {
        FieldSelector::from_name(name).expect("test field name should be valid")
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

    fn insert_test_node(manager: &NodeManager<'_>) {
        let mut node = CanNode::new(RegistrationInfo {
            telemetry_count: 1,
            parameter_count: 1,
            firmware_hash: 0,
            protocol_hash: 0,
            device_name: "ECU".to_string(),
        });
        node.telemetry_fields.insert(
            10,
            FieldInfo {
                data_type: CanDataType::UInt16,
                name: "pressure_adc".to_string(),
            },
        );
        node.parameter_fields.insert(
            20,
            FieldInfo {
                data_type: CanDataType::UInt8,
                name: "valve_raw".to_string(),
            },
        );
        node.values
            .insert(10, (clock::now(), CanDataValue::UInt16(198)));

        manager.can_nodes.insert(5, node);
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
}
