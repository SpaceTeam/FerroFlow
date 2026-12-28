//! Helpers shared by the tests of the `node_manager` modules.

use crate::common::clock;
use liquidcan::{CanMessageId, payloads::CanDataValue};

use crate::nodes::FieldSelector;
use crate::nodes::can_node::{CanNode, FieldInfo, RegistrationInfo};
use crate::nodes::mapping::Mapping;

use super::NodeManager;
use liquidcan::payloads::CanDataType;

pub(super) fn test_mapping() -> Mapping {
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

pub(super) fn field_selector(name: &str) -> FieldSelector {
    FieldSelector::from_name(name).expect("test field name should be valid")
}

pub(super) fn insert_test_node(manager: &NodeManager<'_>) {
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

pub(super) fn message_from_node(node_id: u8) -> CanMessageId {
    CanMessageId::new()
        .with_sender_id(node_id)
        .with_receiver_id(liquidcan::NODE_ID_SERVER)
}
