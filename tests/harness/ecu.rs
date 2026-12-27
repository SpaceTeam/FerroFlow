use std::process::Command;

use testcontainers::{Container, GenericImage, ImageExt, core::WaitFor, runners::SyncRunner};

use super::Vcan;

/// An emulated ECU, stopped on drop.
pub struct Ecu {
    container: Container<GenericImage>,
}

impl Ecu {
    /// Starts an ECU with the given telemetry and parameter definitions (ECUEmulator config
    /// format) and waits until it has announced itself. It sends telemetry 10 times a second.
    pub fn start(vcan: &Vcan, node_id: u8, name: &str, fields: &str) -> Self {
        let config = format!(
            r#"
node_id = {node_id}
device_name = "{name}"
can_interface = "{}"
frequency = 10
firmware_hash = "0x123"
liquid_hash = "0x123"
{fields}
"#,
            vcan.interface()
        );
        let container = GenericImage::new("tuwienspaceteam/ecuemulator", "latest")
            .with_wait_for(WaitFor::message_on_stdout("Starting ECUEmulator"))
            .with_network("host")
            .with_env_var("CONFIG_PATH", "/config/config.toml")
            .with_copy_to("/config/config.toml", config.into_bytes())
            .start()
            .expect("ECUEmulator should start");
        Self { container }
    }

    /// Turns the ECU off without any goodbye, like cutting its power.
    pub fn power_off(self) {
        self.container
            .stop_with_timeout(Some(0))
            .expect("ECUEmulator should stop");
    }

    /// Stops the ECU from doing anything until it is unfrozen, without losing its state.
    pub fn freeze(&self) {
        self.docker("pause");
    }

    pub fn unfreeze(&self) {
        self.docker("unpause");
    }

    fn docker(&self, command: &str) {
        let output = Command::new("docker")
            .args([command, self.container.id()])
            .output()
            .expect("docker should run");
        assert!(
            output.status.success(),
            "docker {command} failed: {output:?}"
        );
    }
}
