//! Handles parsing and storing the configuration of FerroFlow

use anyhow::{Context, Result};
use config as config_builder;
use serde::{Deserialize, Serialize};

const DEFAULT_HEARTBEAT_BACKOFF_MULTIPLIER: u32 = 2;
const DEFAULT_HEARTBEAT_MAX_PERIOD: u32 = 60;
const DEFAULT_HEARTBEAT_MAX_UNANSWERED: u32 = 5;

#[derive(Deserialize, Serialize, Debug)]
pub struct HeartbeatConfig {
    pub period: u32,
    #[serde(default = "default_heartbeat_backoff_multiplier")]
    pub backoff_multiplier: u32,
    #[serde(default = "default_heartbeat_max_period")]
    pub max_period: u32,
    #[serde(default = "default_heartbeat_max_unanswered")]
    pub max_unanswered: u32,
}

#[derive(Deserialize, Serialize, Debug)]
pub struct Config {
    pub can_bus_interfaces: Vec<String>,
    pub heartbeat: HeartbeatConfig,
    pub database_url: String,
    pub mapping_path: String,
    #[serde(default)]
    pub webserver_socket: WebserverSocketConfig,
}

/// Keys missing from the config file fall back to the defaults below.
#[derive(Deserialize, Serialize, Debug, Clone)]
#[serde(default)]
pub struct WebserverSocketConfig {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub reconnect_period_ms: u64,
}

impl Default for WebserverSocketConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: "127.0.0.1".to_string(),
            port: 8080,
            reconnect_period_ms: 3000,
        }
    }
}

pub fn load_config(path: &str) -> Result<Config> {
    let config = config_builder::Config::builder()
        .add_source(config::File::with_name(path))
        .build()?;

    config
        .try_deserialize()
        .with_context(|| format!("Failed to deserialize config from {}", path))
}

fn default_heartbeat_backoff_multiplier() -> u32 {
    DEFAULT_HEARTBEAT_BACKOFF_MULTIPLIER
}

fn default_heartbeat_max_period() -> u32 {
    DEFAULT_HEARTBEAT_MAX_PERIOD
}

fn default_heartbeat_max_unanswered() -> u32 {
    DEFAULT_HEARTBEAT_MAX_UNANSWERED
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_webserver_socket_section_falls_back_to_defaults() {
        let config: Config = config_builder::Config::builder()
            .add_source(config_builder::File::from_str(
                r#"
can_bus_interfaces: [can0]
heartbeat:
  period: 1
database_url: ""
mapping_path: ""
webserver_socket:
  enabled: true
"#,
                config_builder::FileFormat::Yaml,
            ))
            .build()
            .expect("config should build")
            .try_deserialize()
            .expect("partial webserver_socket section should deserialize");

        assert!(config.webserver_socket.enabled);
        assert_eq!(config.webserver_socket.host, "127.0.0.1");
        assert_eq!(config.webserver_socket.port, 8080);
        assert_eq!(config.webserver_socket.reconnect_period_ms, 3000);
    }
}
