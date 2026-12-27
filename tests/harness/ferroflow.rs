use std::{
    fs::{self, File},
    path::PathBuf,
    process::{Child, Command},
    thread,
};

use super::{Vcan, Webserver};

pub struct FerroFlowConfig<'a> {
    pub vcan: &'a Vcan,
    pub webserver: &'a Webserver,
    /// Contents of the mapping file.
    pub mapping: &'a str,
    /// Empty for no database.
    pub database_url: &'a str,
}

/// The real `ferro_flow` binary, running in its own directory. Killed on drop.
pub struct FerroFlow {
    process: Child,
    directory: PathBuf,
}

impl FerroFlow {
    pub fn start(config: FerroFlowConfig<'_>) -> Self {
        let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(config.vcan.interface());
        fs::create_dir_all(directory.join("mapping")).unwrap();
        fs::write(directory.join("mapping/mapping.toml"), config.mapping).unwrap();
        fs::write(
            directory.join("config.yml"),
            format!(
                r#"
can_bus_interfaces: ["{interface}"]
heartbeat:
  period: 1
  backoff_multiplier: 1
  max_unanswered: 2
database_url: "{database_url}"
mapping_path: mapping
webserver_socket:
  enabled: true
  port: {port}
  reconnect_period_ms: 200
"#,
                interface = config.vcan.interface(),
                database_url = config.database_url,
                port = config.webserver.port(),
            ),
        )
        .unwrap();

        let log = File::create(directory.join("log")).unwrap();
        let process = Command::new(env!("CARGO_BIN_EXE_ferro_flow"))
            .current_dir(&directory)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .expect("ferro_flow should start");
        Self { process, directory }
    }
}

impl Drop for FerroFlow {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        if thread::panicking() {
            let log = fs::read_to_string(self.directory.join("log")).unwrap_or_default();
            eprintln!("--- FerroFlow log ---\n{log}--- end of FerroFlow log ---");
        }
        let _ = fs::remove_dir_all(&self.directory);
    }
}
