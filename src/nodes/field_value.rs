use anyhow::{Result, bail};
use jiff::Timestamp;
use liquidcan::payloads::{CanDataType, CanDataValue};
use serde::Deserialize;

/// Identifies a registered field within the current FerroFlow runtime.
///
/// LiquidCAN node and field IDs are runtime identities and are not assumed to
/// remain stable across node restarts or registration changes.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct FieldKey {
    pub node_id: u8,
    pub field_id: u8,
}

/// Describes whether a registered field is telemetry or a writable parameter.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum FieldKind {
    Parameter,
    Telemetry,
}

impl FieldKind {
    /// The lowercase name used in mapping files, socket messages and the database.
    pub fn as_str(self) -> &'static str {
        match self {
            FieldKind::Parameter => "parameter",
            FieldKind::Telemetry => "telemetry",
        }
    }
}

/// Describes a registered field and its optional application-facing alias.
#[derive(Clone, Debug, PartialEq)]
pub struct FieldDescriptor {
    pub key: FieldKey,
    pub node_name: String,
    /// The unqualified field name reported by the LiquidCAN node.
    pub raw_field_name: String,
    pub mapped_name: Option<String>,
    pub kind: FieldKind,
    pub data_type: CanDataType,
}

impl FieldDescriptor {
    pub fn qualified_raw_name(&self) -> String {
        format!("{}:{}", self.node_name, self.raw_field_name)
    }
}

/// What caused a field update.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldUpdateSource {
    /// A periodic telemetry group update from the node.
    TelemetryUpdate,
    /// A node's answer to a field get request.
    FieldGetRes,
    /// A node's confirmation of a parameter write.
    ParameterSetConfirmation,
}

impl FieldUpdateSource {
    /// The name used in the database.
    pub fn as_str(self) -> &'static str {
        match self {
            FieldUpdateSource::TelemetryUpdate => "telemetry_update",
            FieldUpdateSource::FieldGetRes => "field_get_response",
            FieldUpdateSource::ParameterSetConfirmation => "parameter_set_confirmation",
        }
    }
}

/// A new value of a registered field, as it was stored in the cache.
#[derive(Clone, Debug)]
pub struct FieldUpdate {
    pub field: FieldDescriptor,
    pub timestamp: Timestamp,
    pub value: CanDataValue,
    pub source: FieldUpdateSource,
}

/// Converts a decoded value to JSON for the database and the socket.
pub fn can_data_value_to_json(value: &CanDataValue) -> serde_json::Value {
    match value {
        CanDataValue::Float32(v) => serde_json::json!(v),
        CanDataValue::Int32(v) => serde_json::json!(v),
        CanDataValue::Int16(v) => serde_json::json!(v),
        CanDataValue::Int8(v) => serde_json::json!(v),
        CanDataValue::UInt32(v) => serde_json::json!(v),
        CanDataValue::UInt16(v) => serde_json::json!(v),
        CanDataValue::UInt8(v) => serde_json::json!(v),
        CanDataValue::Boolean(v) => serde_json::json!(v),
        CanDataValue::Raw(items) => serde_json::json!(items),
    }
}

/// Selects a field independently of whether its raw or mapped value is needed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FieldSelector {
    Key {
        key: FieldKey,
    },
    RawName {
        node_name: String,
        raw_field_name: String,
    },
    MappedName {
        mapped_name: String,
    },
}

impl FieldSelector {
    /// Parses the legacy name convention used by sequences and the socket API.
    ///
    /// A name containing `:` is a qualified raw name (`node:field`); any other
    /// non-empty name is a mapped name.
    pub fn from_name(name: &str) -> Result<Self> {
        if name.is_empty() {
            bail!("field name must not be empty");
        }

        if let Some((node_name, raw_field_name)) = name.split_once(':') {
            if node_name.is_empty() || raw_field_name.is_empty() {
                bail!("raw field name must have the form node_name:field_name");
            }
            if raw_field_name.contains(':') {
                bail!("raw field name must contain exactly one ':' separator");
            }

            Ok(Self::RawName {
                node_name: node_name.to_owned(),
                raw_field_name: raw_field_name.to_owned(),
            })
        } else {
            Ok(Self::MappedName {
                mapped_name: name.to_owned(),
            })
        }
    }
}

impl From<FieldKey> for FieldSelector {
    fn from(key: FieldKey) -> Self {
        Self::Key { key }
    }
}

impl TryFrom<&str> for FieldSelector {
    type Error = anyhow::Error;

    fn try_from(name: &str) -> Result<Self> {
        Self::from_name(name)
    }
}

/// Selects which representation of a field value is read or written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValueRepresentation {
    Raw,
    Mapped,
}

#[cfg(test)]
mod tests {
    use super::{FieldKey, FieldSelector};

    #[test]
    fn parses_mapped_and_qualified_raw_names() {
        assert_eq!(
            FieldSelector::from_name("tank_pressure").unwrap(),
            FieldSelector::MappedName {
                mapped_name: "tank_pressure".to_owned(),
            }
        );
        assert_eq!(
            FieldSelector::from_name("ECU:pressure_adc").unwrap(),
            FieldSelector::RawName {
                node_name: "ECU".to_owned(),
                raw_field_name: "pressure_adc".to_owned(),
            }
        );
    }

    #[test]
    fn rejects_invalid_field_names() {
        assert!(FieldSelector::from_name("").is_err());
        assert!(FieldSelector::from_name(":field").is_err());
        assert!(FieldSelector::from_name("node:").is_err());
        assert!(FieldSelector::from_name("node:field:extra").is_err());
    }

    #[test]
    fn creates_key_selector_from_key() {
        let key = FieldKey {
            node_id: 5,
            field_id: 10,
        };
        assert_eq!(FieldSelector::from(key), FieldSelector::Key { key });
    }
}
