//! Everything around FerroFlow in the end-to-end tests: CAN bus, ECUs and webserver.

mod ecu;
mod ferroflow;
mod vcan;
mod webserver;

pub use ecu::Ecu;
pub use ferroflow::{FerroFlow, FerroFlowConfig};
pub use vcan::Vcan;
pub use webserver::{Connection, Webserver};
