use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// A virtual CAN bus of its own for one test, removed on drop.
pub struct Vcan {
    interface: String,
}

impl Vcan {
    pub fn new() -> Self {
        // Interface names are limited to 15 characters.
        let pid = std::process::id() % 1_000_000;
        let interface = format!("vcan{pid}-{}", COUNTER.fetch_add(1, Ordering::Relaxed));
        assert!(
            run_helper("up", &interface),
            "failed to create {interface}; see \"Integration tests\" in the README for the setup"
        );
        Self { interface }
    }

    pub fn interface(&self) -> &str {
        &self.interface
    }
}

impl Drop for Vcan {
    fn drop(&mut self) {
        if !run_helper("down", &self.interface) {
            eprintln!("failed to remove {}", self.interface);
        }
    }
}

fn run_helper(action: &str, interface: &str) -> bool {
    match Command::new("ferroflow-vcan")
        .args([action, interface])
        .output()
    {
        Ok(output) => {
            if !output.status.success() {
                eprintln!("{}", String::from_utf8_lossy(&output.stderr));
            }
            output.status.success()
        }
        Err(error) => {
            eprintln!("failed to run ferroflow-vcan: {error}");
            false
        }
    }
}
