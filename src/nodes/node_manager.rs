mod command;
mod field_resolution;
mod registration;
mod snapshots;
#[cfg(test)]
mod test_helpers;
mod updates;
mod values;

pub use snapshots::{FieldValueSnapshot, NodeSnapshot, NodeValuesSnapshot};

use std::{collections::HashMap, sync::Mutex, time::Instant};

use anyhow::anyhow;
use anyhow::{Result, bail};
use dashmap::DashMap;
use liquidcan::{CanMessage, CanMessageId};

use registration::is_client_node_id;

use super::can_node::CanNode;
use crate::events;
use crate::nodes::heartbeat;
use crate::nodes::mapping::Mapping;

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

    pub fn get_nodes(&self) -> &DashMap<u8, CanNode> {
        &self.can_nodes
    }
}
