//! Code for managing socket connections to the frontend.

use std::{
    collections::HashMap,
    io::{ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    sync::{
        Arc,
        mpsc::{self, TryRecvError},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::common::clock;

use crate::{
    config::WebserverSocketConfig,
    events::{self, Event, EventKind},
    nodes::{
        ChangedBy, FieldKey, FieldKind, FieldSelector, FieldUpdate, FieldUpdateSource,
        FieldValueSnapshot, NodeManager, NodeValuesSnapshot,
    },
};

/// Every message starts with its length as a big-endian `u32`.
const LENGTH_PREFIX_LEN: usize = 4;
/// Commands from the webserver are small; a longer message means a broken client or a corrupted
/// length prefix, and would otherwise make FerroFlow allocate a huge buffer.
const MAX_INCOMING_MESSAGE_LEN: usize = 1024 * 1024;
const SOCKET_POLL_PERIOD: Duration = Duration::from_millis(50);
/// How long telemetry updates are collected before they are sent as one `telemetry_delta`.
const TELEMETRY_DELTA_INTERVAL: Duration = Duration::from_millis(50);
/// How long a read waits for incoming data before the worker goes back to handling events.
const SOCKET_READ_TIMEOUT: Duration = Duration::from_millis(1);
/// A webserver that doesn't accept any data for this long is treated as gone.
const SOCKET_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub fn spawn_webserver_socket_worker<'a>(
    config: WebserverSocketConfig,
    node_manager: &'a NodeManager<'a>,
    event_dispatcher: &'a events::EventDispatcher,
    scope: &'a thread::Scope<'a, '_>,
) {
    let (tx, rx) = mpsc::channel::<events::Event>();
    event_dispatcher.subscribe(
        tx,
        vec![
            EventKind::Shutdown,
            EventKind::FieldUpdated,
            EventKind::NodeError,
            EventKind::NodeListUpdated,
        ],
        "Webserver socket thread",
    );

    scope.spawn(move || socket_worker(config, node_manager, rx));
}

fn socket_worker(
    config: WebserverSocketConfig,
    node_manager: &NodeManager<'_>,
    rx: mpsc::Receiver<events::Event>,
) {
    let reconnect_period = Duration::from_millis(config.reconnect_period_ms);
    let address = match resolve_socket_addr(&config) {
        Ok(address) => address,
        Err(error) => {
            eprintln!("Failed to resolve webserver socket address: {error:#}");
            return;
        }
    };

    loop {
        match TcpStream::connect(address) {
            Ok(mut stream) => {
                println!("Connected to webserver socket at {address}");
                let result = configure_stream(&stream)
                    .and_then(|()| connected_socket_worker(&mut stream, node_manager, &rx));
                if let Err(error) = result {
                    eprintln!("Error in webserver socket worker: {error:#}");
                } else {
                    println!("Webserver socket worker exiting gracefully.");
                    return;
                }
            }
            Err(error) => {
                eprintln!("Failed to connect to webserver socket at {address}: {error:#}");
            }
        }

        if !discard_events_until(&rx, Instant::now() + reconnect_period) {
            return;
        }
    }
}

/// Reads time out quickly so the worker can poll for events in between, while writes block
/// (up to a timeout) so a message is never cut off halfway when the send buffer is full.
fn configure_stream(stream: &TcpStream) -> Result<()> {
    stream
        .set_read_timeout(Some(SOCKET_READ_TIMEOUT))
        .context("failed to set webserver socket read timeout")?;
    stream
        .set_write_timeout(Some(SOCKET_WRITE_TIMEOUT))
        .context("failed to set webserver socket write timeout")?;
    Ok(())
}

/// Drops queued events until `deadline` has passed and no more events are queued. A new
/// connection starts with full snapshots, so events that were queued while disconnected are not
/// needed. Returns `false` if the worker should stop (on `Shutdown` or when all senders are gone).
fn discard_events_until(rx: &mpsc::Receiver<events::Event>, deadline: Instant) -> bool {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(remaining) {
            Ok(Event::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => return false,
            Ok(_) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => return true,
        }
    }
}

/// State of one webserver connection.
#[derive(Default)]
struct ConnectionState {
    /// The `sequence` number of the next `telemetry` or `telemetry_delta` message. Each connection
    /// starts at 0, so a client can tell from a gap that it missed a message.
    next_telemetry_sequence: u64,
    deltas: TelemetryDeltaBuffer,
}

impl ConnectionState {
    fn new() -> Self {
        Self::default()
    }

    fn take_telemetry_sequence(&mut self) -> u64 {
        let sequence = self.next_telemetry_sequence;
        self.next_telemetry_sequence += 1;
        sequence
    }
}

/// Telemetry updates waiting to be sent as one `telemetry_delta`. Only the latest update per field
/// is kept; the database gets every update separately.
#[derive(Default)]
struct TelemetryDeltaBuffer {
    pending: HashMap<FieldKey, Arc<FieldUpdate>>,
    /// Set when the first update arrives and not moved by later ones, so constant traffic can't
    /// postpone a flush.
    flush_at: Option<Instant>,
}

impl TelemetryDeltaBuffer {
    fn push(&mut self, update: Arc<FieldUpdate>, now: Instant) {
        self.flush_at.get_or_insert(now + TELEMETRY_DELTA_INTERVAL);
        self.pending.insert(update.field.key, update);
    }

    /// How long until the pending updates are due, or `None` if nothing is pending.
    fn time_until_flush(&self, now: Instant) -> Option<Duration> {
        self.flush_at
            .map(|flush_at| flush_at.saturating_duration_since(now))
    }

    fn is_due(&self, now: Instant) -> bool {
        self.flush_at.is_some_and(|flush_at| now >= flush_at)
    }

    /// Removes and returns the pending updates, ordered by node and field ID.
    fn take(&mut self) -> Vec<Arc<FieldUpdate>> {
        self.flush_at = None;
        let mut updates: Vec<_> = self.pending.drain().map(|(_, update)| update).collect();
        updates.sort_by_key(|update| (update.field.key.node_id, update.field.key.field_id));
        updates
    }

    fn clear(&mut self) {
        self.pending.clear();
        self.flush_at = None;
    }
}

/// Runs one connection until shutdown (`Ok`) or until the connection fails or is closed (`Err`).
fn connected_socket_worker(
    stream: &mut TcpStream,
    node_manager: &NodeManager<'_>,
    rx: &mpsc::Receiver<events::Event>,
) -> Result<()> {
    let mut msg_buf = Vec::new();

    // Everything queued so far is covered by the full snapshots sent below.
    if !discard_events_until(rx, Instant::now()) {
        return Ok(());
    }

    let mut state = ConnectionState::new();
    send_nodes_message(stream, node_manager)?;
    send_telemetry_message(stream, node_manager, &mut state)?;
    send_parameters_message(stream, node_manager)?;

    loop {
        let wait = state
            .deltas
            .time_until_flush(Instant::now())
            .map_or(SOCKET_POLL_PERIOD, |until_flush| {
                until_flush.min(SOCKET_POLL_PERIOD)
            });
        match rx.recv_timeout(wait) {
            Ok(Event::Shutdown) => return Ok(()),
            Ok(event) => handle_event(stream, node_manager, event, &mut state)?,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }

        loop {
            match rx.try_recv() {
                Ok(Event::Shutdown) => return Ok(()),
                Ok(event) => handle_event(stream, node_manager, event, &mut state)?,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return Ok(()),
            }
        }

        if state.deltas.is_due(Instant::now()) {
            send_telemetry_delta(stream, node_manager, &mut state)?;
        }

        while let Some(msg_len) = read_message(stream, &mut msg_buf)? {
            msg_buf.drain(..LENGTH_PREFIX_LEN);
            if let Err(error) =
                handle_command(stream, node_manager, &msg_buf[..msg_len], &mut state)
            {
                eprintln!("Error handling webserver command: {error:#}");
                send_error_message(stream, format!("{error:#}"))?;
            }
            msg_buf.drain(..msg_len);
        }
    }
}

fn handle_event(
    stream: &mut TcpStream,
    node_manager: &NodeManager<'_>,
    event: Event,
    state: &mut ConnectionState,
) -> Result<()> {
    match event {
        Event::NodeListUpdated => {
            // Send outstanding telemetry deltas first, so the client does not later receive telemetry
            // for nodes that have been removed or modified.
            send_telemetry_delta(stream, node_manager, state)?;
            send_nodes_message(stream, node_manager)
        }
        Event::FieldUpdated(update) => {
            let node_id = update.field.key.node_id;
            // Messages are built from the sample carried by the event rather than from the cache,
            // which may already hold a newer value.
            match update.source {
                FieldUpdateSource::FieldGetRes => send_message(
                    stream,
                    "field_get_response",
                    FieldValueContent::from_field(
                        node_id,
                        field_value_snapshot(node_manager, &update),
                    ),
                ),
                FieldUpdateSource::ParameterSetConfirmation => send_message(
                    stream,
                    "parameter_set_confirmation",
                    ParameterSetConfirmationContent {
                        parameter: FieldValueContent::from_field(
                            node_id,
                            field_value_snapshot(node_manager, &update),
                        ),
                        changed_by: update.changed_by,
                    },
                ),
                FieldUpdateSource::TelemetryUpdate => {
                    state.deltas.push(update, Instant::now());
                    Ok(())
                }
            }
        }
        Event::NodeError { message, .. } => send_error_message(stream, message),
        _ => Ok(()),
    }
}

fn field_value_snapshot(
    node_manager: &NodeManager<'_>,
    update: &FieldUpdate,
) -> FieldValueSnapshot {
    node_manager.field_value_snapshot(&update.field, update.timestamp, &update.value)
}

/// Sends the pending telemetry updates as one `telemetry_delta` message.
fn send_telemetry_delta(
    stream: &mut TcpStream,
    node_manager: &NodeManager<'_>,
    state: &mut ConnectionState,
) -> Result<()> {
    let updates = state.deltas.take();
    if updates.is_empty() {
        return Ok(());
    }

    let mut nodes: Vec<NodeValuesSnapshot> = Vec::new();
    for update in updates {
        let field = field_value_snapshot(node_manager, &update);
        // Updates are sorted by node, so a node's fields are consecutive.
        match nodes.last_mut() {
            Some(node) if node.id == update.field.key.node_id => node.values.push(field),
            _ => nodes.push(NodeValuesSnapshot {
                id: update.field.key.node_id,
                name: update.field.node_name.clone(),
                values: vec![field],
            }),
        }
    }

    send_message(
        stream,
        "telemetry_delta",
        TelemetryDeltaContent {
            sequence: state.take_telemetry_sequence(),
            timestamp: clock::now().as_millisecond(),
            nodes: telemetry_nodes_from_snapshots(nodes),
        },
    )
}

fn handle_command(
    stream: &mut TcpStream,
    node_manager: &NodeManager<'_>,
    message: &[u8],
    state: &mut ConnectionState,
) -> Result<()> {
    let incoming: IncomingMessage = serde_json::from_slice(message)
        .with_context(|| "failed to decode webserver command as JSON")?;

    match incoming.message_type.as_str() {
        "set_parameter" => {
            let command: SetParameterCommand = serde_json::from_value(incoming.content)
                .with_context(|| "invalid set_parameter command content")?;

            match command.field {
                FieldReference::Mapped { field_name } => {
                    let value = command
                        .value
                        .as_f64()
                        .with_context(|| format!("parameter {field_name} requires a number"))?;
                    let selector = FieldSelector::from_name(&field_name)?;
                    node_manager.set_mapped_value(&selector, value)
                }
                FieldReference::Raw { field_name } => {
                    let selector = FieldSelector::from_name(&field_name)?;
                    node_manager.set_raw_value(&selector, command.value)
                }
            }
        }
        "request_field" => {
            let command: RequestFieldCommand = serde_json::from_value(incoming.content)
                .with_context(|| "invalid request_field command content")?;
            request_field(node_manager, &command.field)?;

            Ok(())
        }
        "get_nodes" => send_nodes_message(stream, node_manager),
        "get_parameters" => send_parameters_message(stream, node_manager),
        "get_telemetry" => send_telemetry_message(stream, node_manager, state),
        other => bail!("unsupported command type {other}"),
    }
}

fn send_nodes_message(stream: &mut TcpStream, node_manager: &NodeManager<'_>) -> Result<()> {
    let nodes = node_manager
        .nodes_snapshot()
        .into_iter()
        .map(|node| NodeContent {
            id: node.id,
            name: node.name,
            fields: node
                .fields
                .into_iter()
                .map(|field| FieldContent {
                    id: field.id,
                    name: field.name,
                    raw_name: field.raw_name,
                    mapped_name: field.mapped_name,
                    kind: field.kind,
                })
                .collect(),
        })
        .collect();
    send_message(stream, "nodes", NodesContent { nodes })
}

fn request_field(node_manager: &NodeManager<'_>, field_reference: &FieldReference) -> Result<()> {
    let field_name = match field_reference {
        FieldReference::Mapped { field_name } | FieldReference::Raw { field_name } => field_name,
    };
    let selector = FieldSelector::from_name(field_name)?;
    node_manager.request_value(&selector)
}

/// Sends the latest cached values of all telemetry fields. Pending deltas are dropped, since this
/// message already contains their values (or newer ones).
fn send_telemetry_message(
    stream: &mut TcpStream,
    node_manager: &NodeManager<'_>,
    state: &mut ConnectionState,
) -> Result<()> {
    state.deltas.clear();
    send_message(
        stream,
        "telemetry",
        TelemetryContent {
            sequence: state.take_telemetry_sequence(),
            timestamp: clock::now().as_millisecond(),
            nodes: telemetry_nodes_from_snapshots(node_manager.telemetry_snapshot()),
        },
    )
}

fn telemetry_nodes_from_snapshots(snapshots: Vec<NodeValuesSnapshot>) -> Vec<TelemetryNodeContent> {
    snapshots
        .into_iter()
        .map(|node| TelemetryNodeContent {
            id: node.id,
            name: node.name,
            telemetry: node
                .values
                .into_iter()
                .map(FieldSampleContent::from)
                .collect(),
        })
        .collect()
}

/// Sends the latest cached values of all parameters.
fn send_parameters_message(stream: &mut TcpStream, node_manager: &NodeManager<'_>) -> Result<()> {
    let nodes = node_manager
        .parameter_snapshot()
        .into_iter()
        .map(|node| ParameterNodeContent {
            id: node.id,
            name: node.name,
            parameters: node
                .values
                .into_iter()
                .map(FieldSampleContent::from)
                .collect(),
        })
        .collect();
    send_message(
        stream,
        "parameters",
        ParametersContent {
            timestamp: clock::now().as_millisecond(),
            nodes,
        },
    )
}

fn send_error_message(stream: &mut TcpStream, message: String) -> Result<()> {
    send_message(stream, "error", ErrorContent { message })
}

fn send_message<T: Serialize>(
    stream: &mut TcpStream,
    message_type: &'static str,
    content: T,
) -> Result<()> {
    // Build the whole frame (length prefix + JSON) first so it goes out in a single write.
    let mut frame = vec![0_u8; LENGTH_PREFIX_LEN];
    serde_json::to_writer(
        &mut frame,
        &OutgoingMessage {
            message_type,
            content,
        },
    )?;
    let payload_len = frame.len() - LENGTH_PREFIX_LEN;
    let len = u32::try_from(payload_len)
        .with_context(|| format!("socket message too large: {payload_len} bytes"))?;
    frame[..LENGTH_PREFIX_LEN].copy_from_slice(&len.to_be_bytes());

    stream.write_all(&frame)?;
    Ok(())
}

/// Attempts to read a single message from the socket.
///
/// Returns the message length if a complete message (including its length prefix) is at the start
/// of `message_buffer`, `Ok(None)` if no complete message is available yet, and an error once the
/// peer has closed the connection and no complete message is left, or if the message is too long.
fn read_message(stream: &mut TcpStream, message_buffer: &mut Vec<u8>) -> Result<Option<usize>> {
    // Do we already have a full message in the buffer from a previous read?
    if let Some(msg_len) = complete_message_len(message_buffer)? {
        return Ok(Some(msg_len));
    }

    // Read more data
    let mut scratch = [0_u8; 4096];
    let mut peer_closed = false;

    loop {
        match stream.read(&mut scratch) {
            Ok(0) => {
                peer_closed = true;
                break;
            }
            Ok(bytes_read) => message_buffer.extend_from_slice(&scratch[..bytes_read]),
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }

    // Do we have a full message now?
    if let Some(msg_len) = complete_message_len(message_buffer)? {
        Ok(Some(msg_len))
    } else if peer_closed {
        bail!("webserver closed the connection")
    } else {
        Ok(None)
    }
}

fn message_len_from_buffer(buffer: &[u8]) -> Option<usize> {
    let prefix = buffer.get(..LENGTH_PREFIX_LEN)?;
    Some(u32::from_be_bytes(prefix.try_into().expect("prefix has 4 bytes")) as usize)
}

/// Returns the length of the message at the start of `buffer` if it has been received completely.
fn complete_message_len(buffer: &[u8]) -> Result<Option<usize>> {
    let Some(len) = message_len_from_buffer(buffer) else {
        return Ok(None);
    };
    ensure!(
        len <= MAX_INCOMING_MESSAGE_LEN,
        "received a message of {len} bytes, more than the limit of {MAX_INCOMING_MESSAGE_LEN} bytes"
    );
    Ok((buffer.len() >= LENGTH_PREFIX_LEN + len).then_some(len))
}

fn resolve_socket_addr(config: &WebserverSocketConfig) -> Result<SocketAddr> {
    (config.host.as_str(), config.port)
        .to_socket_addrs()?
        .next()
        .with_context(|| format!("{}:{} resolved to no addresses", config.host, config.port))
}

#[derive(Deserialize)]
struct IncomingMessage {
    #[serde(rename = "type")]
    message_type: String,
    content: serde_json::Value,
}

#[derive(Deserialize)]
struct SetParameterCommand {
    field: FieldReference,
    value: serde_json::Value,
}

#[derive(Deserialize)]
struct RequestFieldCommand {
    field: FieldReference,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq)]
#[serde(tag = "value_type", rename_all = "snake_case")]
enum FieldReference {
    Mapped { field_name: String },
    Raw { field_name: String },
}

#[derive(Serialize)]
struct OutgoingMessage<T> {
    #[serde(rename = "type")]
    message_type: &'static str,
    content: T,
}

#[derive(Serialize)]
struct ErrorContent {
    message: String,
}

#[derive(Serialize)]
struct TelemetryContent {
    sequence: u64,
    timestamp: i64,
    nodes: Vec<TelemetryNodeContent>,
}

#[derive(Serialize)]
struct TelemetryDeltaContent {
    sequence: u64,
    timestamp: i64,
    nodes: Vec<TelemetryNodeContent>,
}

#[derive(Serialize)]
struct TelemetryNodeContent {
    id: u8,
    name: String,
    telemetry: Vec<FieldSampleContent>,
}

#[derive(Serialize)]
struct ParametersContent {
    timestamp: i64,
    nodes: Vec<ParameterNodeContent>,
}

#[derive(Serialize)]
struct ParameterNodeContent {
    id: u8,
    name: String,
    parameters: Vec<FieldSampleContent>,
}

/// One field value in `telemetry`, `telemetry_delta` and `parameters` messages.
#[derive(Serialize)]
struct FieldSampleContent {
    id: u8,
    timestamp: i64,
    name: String,
    raw_name: String,
    mapped_name: Option<String>,
    raw: serde_json::Value,
    value: serde_json::Value,
    unit: String,
    logical: serde_json::Value,
}

impl From<FieldValueSnapshot> for FieldSampleContent {
    fn from(value: FieldValueSnapshot) -> Self {
        Self {
            id: value.id,
            timestamp: value.timestamp.as_millisecond(),
            name: value.name,
            raw_name: value.raw_name,
            mapped_name: value.mapped_name,
            raw: value.raw,
            value: value.value,
            unit: value.unit,
            logical: value.logical,
        }
    }
}

#[derive(Serialize)]
struct NodesContent {
    nodes: Vec<NodeContent>,
}

#[derive(Serialize)]
struct NodeContent {
    id: u8,
    name: String,
    fields: Vec<FieldContent>,
}

#[derive(Serialize)]
struct FieldContent {
    id: u8,
    name: String,
    raw_name: String,
    mapped_name: Option<String>,
    #[serde(rename = "type")]
    kind: FieldKind,
}

/// A single field value, as sent in `field_get_response` and `parameter_set_confirmation`.
#[derive(Serialize)]
struct FieldValueContent {
    timestamp: i64,
    node_id: u8,
    node_name: String,
    raw_name: String,
    mapped_name: Option<String>,
    name: String,
    raw: serde_json::Value,
    value: serde_json::Value,
    unit: String,
    logical: serde_json::Value,
}

impl FieldValueContent {
    fn from_field(node_id: u8, field: FieldValueSnapshot) -> Self {
        Self {
            timestamp: field.timestamp.as_millisecond(),
            node_id,
            node_name: field.node_name,
            raw_name: field.raw_name,
            mapped_name: field.mapped_name,
            name: field.name,
            raw: field.raw,
            value: field.value,
            unit: field.unit,
            logical: field.logical,
        }
    }
}

#[derive(Serialize)]
struct ParameterSetConfirmationContent {
    #[serde(flatten)]
    parameter: FieldValueContent,
    changed_by: Option<ChangedBy>,
}

#[cfg(test)]
mod tests {
    use std::{
        net::TcpListener,
        sync::mpsc,
        time::{Duration, Instant},
    };

    use jiff::Timestamp;
    use liquidcan::{CanMessage, CanMessageId, payloads};
    use serde_json::json;

    use crate::{
        events::{Event, EventDispatcher, EventKind},
        nodes::{NodeManager, mapping::Mapping},
    };

    use super::*;

    #[test]
    fn protocol_parses_mapped_field_reference_with_value_type_and_name() {
        let command: RequestFieldCommand = serde_json::from_value(json!({
            "field": {
                "value_type": "mapped",
                "field_name": "tank_pressure"
            }
        }))
        .expect("mapped protocol field reference should parse");

        assert_eq!(
            command.field,
            FieldReference::Mapped {
                field_name: "tank_pressure".to_string(),
            }
        );
    }

    #[test]
    fn protocol_parses_raw_field_reference_with_value_type_and_name() {
        let command: SetParameterCommand = serde_json::from_value(json!({
            "field": {
                "value_type": "raw",
                "field_name": "ECU:valve_raw"
            },
            "value": 42
        }))
        .expect("raw protocol field reference should parse");

        assert_eq!(
            command.field,
            FieldReference::Raw {
                field_name: "ECU:valve_raw".to_string(),
            }
        );
        assert_eq!(command.value, json!(42));
    }

    #[test]
    fn socket_messages_are_prefixed_with_four_byte_big_endian_json_length() {
        let (mut client, mut server) = tcp_pair();

        send_message(&mut server, "nodes", json!({ "nodes": [] })).expect("message should be sent");

        let mut buffer = Vec::new();
        let len = read_message(&mut client, &mut buffer)
            .expect("read should succeed")
            .expect("message should be complete");

        assert_eq!(message_len_from_buffer(&buffer), Some(len));
        assert_eq!(buffer[0..4], (len as u32).to_be_bytes());

        let body: serde_json::Value =
            serde_json::from_slice(&buffer[LENGTH_PREFIX_LEN..LENGTH_PREFIX_LEN + len])
                .expect("body should be JSON");
        assert_eq!(body, json!({ "type": "nodes", "content": { "nodes": [] } }));
    }

    #[test]
    fn messages_larger_than_64_kib_can_be_sent() {
        let (mut client, mut server) = tcp_pair();
        let text = "x".repeat(100_000);

        thread::scope(|scope| {
            // Sending blocks until the client reads, so it runs on its own thread.
            scope.spawn(|| send_message(&mut server, "test", &text).expect("send should succeed"));

            let mut buffer = Vec::new();
            let start = Instant::now();
            let len = loop {
                match read_message(&mut client, &mut buffer).expect("read should succeed") {
                    Some(len) => break len,
                    None if start.elapsed() < Duration::from_secs(5) => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    None => panic!("message did not arrive"),
                }
            };
            let body: serde_json::Value =
                serde_json::from_slice(&buffer[LENGTH_PREFIX_LEN..LENGTH_PREFIX_LEN + len])
                    .expect("body should be JSON");
            assert_eq!(body["content"].as_str().map(str::len), Some(100_000));
        });
    }

    #[test]
    fn read_message_rejects_oversized_messages() {
        let (mut client, mut server) = tcp_pair();
        client.set_nonblocking(false).unwrap();
        client
            .write_all(&(MAX_INCOMING_MESSAGE_LEN as u32 + 1).to_be_bytes())
            .unwrap();
        configure_stream(&server).unwrap();

        let mut buffer = Vec::new();
        let start = Instant::now();
        let error = loop {
            match read_message(&mut server, &mut buffer) {
                Err(error) => break error,
                Ok(None) if start.elapsed() < Duration::from_secs(2) => {}
                other => panic!("unexpected result: {other:?}"),
            }
        };
        assert!(
            format!("{error:#}").contains("more than the limit"),
            "{error:#}"
        );
    }

    #[test]
    fn get_nodes_command_sends_nodes_message_described_by_protocol() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let mut state = ConnectionState::new();

        handle_command(
            &mut server,
            &manager,
            br#"{"type":"get_nodes","content":{}}"#,
            &mut state,
        )
        .expect("get_nodes should succeed");

        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "nodes");
        assert_eq!(message["content"]["nodes"][0]["id"], 5);
        assert_eq!(message["content"]["nodes"][0]["name"], "ECU");
        assert!(
            message["content"]["nodes"][0]["fields"]
                .as_array()
                .unwrap()
                .contains(&json!({
                    "id": 20,
                    "type": "parameter",
                    "name": "valve_opening",
                    "raw_name": "ECU:valve_raw",
                    "mapped_name": "valve_opening"
                }))
        );
    }

    #[test]
    fn get_telemetry_command_sends_telemetry_message_described_by_protocol() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        // The mocked clock is set in seconds; the protocol uses milliseconds. The value is
        // received at t=100 s and the message is generated at t=200 s.
        clock::set_now(Timestamp::from_second(100).unwrap());
        insert_field_value(&manager, 10, payloads::CanDataValue::Raw(vec![198, 0]));
        clock::set_now(Timestamp::from_second(200).unwrap());
        let mut state = ConnectionState::new();
        handle_command(
            &mut server,
            &manager,
            br#"{"type":"get_telemetry","content":{}}"#,
            &mut state,
        )
        .expect("get_telemetry should succeed");

        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "telemetry");
        assert_eq!(message["content"]["timestamp"], 200_000);
        assert_eq!(message["content"]["sequence"], 0);

        let field = &message["content"]["nodes"][0]["telemetry"][0];
        assert_eq!(field["id"], 10);
        assert_eq!(field["timestamp"], 100_000);
        assert_eq!(field["name"], "tank_pressure");
        assert_eq!(field["raw_name"], "ECU:pressure_adc");
        assert_eq!(field["mapped_name"], "tank_pressure");
        assert_eq!(field["raw"], 198);
        assert_eq!(field["value"], 100.0);
        assert_eq!(field["unit"], "bar");
        assert_eq!(field["logical"], "High");
    }

    #[test]
    fn get_parameters_command_sends_parameter_values() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        clock::set_now(Timestamp::from_second(100).unwrap());
        insert_field_value(&manager, 10, payloads::CanDataValue::Raw(vec![198, 0]));
        insert_field_value(&manager, 20, payloads::CanDataValue::Raw(vec![100]));

        handle_command(
            &mut server,
            &manager,
            br#"{"type":"get_parameters","content":{}}"#,
            &mut ConnectionState::new(),
        )
        .expect("get_parameters should succeed");

        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "parameters");
        assert_eq!(message["content"]["timestamp"], 100_000);
        assert_eq!(message["content"]["nodes"][0]["id"], 5);
        assert_eq!(message["content"]["nodes"][0]["name"], "ECU");
        let parameters = message["content"]["nodes"][0]["parameters"]
            .as_array()
            .unwrap();
        assert_eq!(
            parameters.len(),
            1,
            "telemetry must not appear in parameters"
        );
        assert_eq!(parameters[0]["id"], 20);
        assert_eq!(parameters[0]["timestamp"], 100_000);
        assert_eq!(parameters[0]["name"], "valve_opening");
        assert_eq!(parameters[0]["raw_name"], "ECU:valve_raw");
        assert_eq!(parameters[0]["raw"], 100);
        assert_eq!(parameters[0]["value"], 60.0);
        assert_eq!(parameters[0]["unit"], "%");
    }

    #[test]
    fn request_field_command_dispatches_field_get_request() {
        let (_client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        // Subscribe after registering, so the parameter requests sent on registration are not
        // mistaken for messages caused by the command.
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "socket-test");
        let mut state = ConnectionState::new();

        handle_command(
            &mut server,
            &manager,
            br#"{
                "type": "request_field",
                "content": {
                    "field": { "value_type": "raw", "field_name": "ECU:pressure_adc" }
                }
            }"#,
            &mut state,
        )
        .expect("request_field should succeed");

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
    fn set_parameter_command_dispatches_parameter_set_request() {
        let (_client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        // Subscribe after registering, so the parameter requests sent on registration are not
        // mistaken for messages caused by the command.
        dispatcher.subscribe(tx, vec![EventKind::SendCanMessage], "socket-test");
        let mut state = ConnectionState::new();

        handle_command(
            &mut server,
            &manager,
            br#"{
                "type": "set_parameter",
                "content": {
                    "field": { "value_type": "mapped", "field_name": "valve_opening" },
                    "value": 60.0
                }
            }"#,
            &mut state,
        )
        .expect("set_parameter should succeed");

        match rx.recv_timeout(Duration::from_millis(200)).unwrap() {
            Event::SendCanMessage {
                receiver_node_id,
                message: CanMessage::ParameterSetReq { payload },
            } => {
                assert_eq!(receiver_node_id, 5);
                assert_eq!(payload.parameter_id, 20);
                assert_eq!(payload.value, payloads::CanDataValue::UInt8(100));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn telemetry_excludes_parameters_and_qualifies_unmapped_names() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager);
        insert_field_value(&manager, 10, payloads::CanDataValue::Raw(vec![198, 0]));
        // A parameter value also lands in the cache (e.g. after request_field).
        insert_field_value(&manager, 20, payloads::CanDataValue::Raw(vec![42]));

        send_telemetry_message(&mut server, &manager, &mut ConnectionState::new())
            .expect("telemetry should be sent");

        let message = read_json_message(&mut client);
        let telemetry = message["content"]["nodes"][0]["telemetry"]
            .as_array()
            .expect("telemetry should be an array");
        assert_eq!(
            telemetry.len(),
            1,
            "parameters must not appear in telemetry"
        );
        assert_eq!(telemetry[0]["id"], 10);
        assert_eq!(telemetry[0]["name"], "ECU:pressure_adc");
        assert_eq!(telemetry[0]["raw_name"], "ECU:pressure_adc");
        assert_eq!(telemetry[0]["mapped_name"], serde_json::Value::Null);
    }

    #[test]
    fn telemetry_delta_uses_the_sample_carried_by_the_event() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        clock::set_now(Timestamp::from_second(100).unwrap());
        // The cache already holds a newer value than the one in the event below.
        insert_field_value(&manager, 10, payloads::CanDataValue::Raw(vec![200, 0]));

        let mut state = ConnectionState::new();
        handle_event(
            &mut server,
            &manager,
            field_update(
                &manager,
                10,
                Timestamp::from_second(50).unwrap(),
                payloads::CanDataValue::UInt16(198),
                FieldUpdateSource::TelemetryUpdate,
            ),
            &mut state,
        )
        .expect("update should be buffered");
        send_telemetry_delta(&mut server, &manager, &mut state).expect("delta should be sent");

        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "telemetry_delta");
        let field = &message["content"]["nodes"][0]["telemetry"][0];
        assert_eq!(field["raw"], 198);
        assert_eq!(field["timestamp"], 50_000);
    }

    #[test]
    fn pending_telemetry_is_sent_before_a_changed_node_list() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let mut state = ConnectionState::new();

        let update = field_update(
            &manager,
            10,
            Timestamp::from_second(50).unwrap(),
            payloads::CanDataValue::UInt16(198),
            FieldUpdateSource::TelemetryUpdate,
        );
        handle_event(&mut server, &manager, update, &mut state).unwrap();
        // The node announces itself again, which removes its old registration.
        manager
            .handle_node_info_announcement(
                CanMessageId::new().with_sender_id(5),
                payloads::NodeInfoResPayload {
                    tel_count: 1,
                    par_count: 0,
                    firmware_hash: 0,
                    liquid_hash: 0,
                    device_name: "ECU".try_into().unwrap(),
                },
            )
            .unwrap();
        handle_event(&mut server, &manager, Event::NodeListUpdated, &mut state).unwrap();

        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "telemetry_delta");
        assert_eq!(message["content"]["nodes"][0]["telemetry"][0]["raw"], 198);
        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "nodes");
        assert_eq!(message["content"]["nodes"], json!([]));
        assert!(state.deltas.take().is_empty(), "nothing is sent twice");
    }

    #[test]
    fn parameter_set_confirmation_is_sent_to_the_webserver() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![EventKind::FieldUpdated], "test-listener");

        for (status, changed_by) in [
            (payloads::ParameterSetStatus::Success, "ferroflow"),
            (payloads::ParameterSetStatus::NodeToNodeModification, "node"),
        ] {
            manager
                .handle_can_message_from_node(
                    CanMessageId::new().with_sender_id(5),
                    CanMessage::ParameterSetConfirmation {
                        payload: payloads::ParameterSetConfirmationPayload {
                            parameter_id: 20,
                            status,
                            value: payloads::CanDataValue::UInt8(100),
                        },
                    },
                )
                .expect("confirmation should be handled");
            handle_event(
                &mut server,
                &manager,
                rx.recv_timeout(Duration::from_millis(200)).unwrap(),
                &mut ConnectionState::new(),
            )
            .expect("confirmation should be sent");

            let message = read_json_message(&mut client);
            assert_eq!(message["type"], "parameter_set_confirmation");
            assert_eq!(message["content"]["name"], "valve_opening");
            assert_eq!(message["content"]["raw_name"], "ECU:valve_raw");
            assert_eq!(message["content"]["raw"], 100);
            assert_eq!(message["content"]["value"], 60.0);
            assert_eq!(message["content"]["changed_by"], changed_by);
        }
    }

    #[test]
    fn node_errors_are_sent_as_errors() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());

        handle_event(
            &mut server,
            &manager,
            Event::NodeError {
                node_id: 5,
                field_id: Some(20),
                message: "node rejected setting parameter ECU:valve_raw: ParameterLocked"
                    .to_string(),
            },
            &mut ConnectionState::new(),
        )
        .expect("error should be sent");

        assert_eq!(
            read_json_message(&mut client),
            json!({
                "type": "error",
                "content": {
                    "message": "node rejected setting parameter ECU:valve_raw: ParameterLocked"
                }
            })
        );
    }

    #[test]
    fn read_message_returns_buffered_message_then_reports_closed_connection() {
        let (mut client, mut server) = tcp_pair();
        client.set_nonblocking(false).unwrap();
        send_message(&mut client, "get_nodes", json!({})).expect("message should be sent");
        drop(client);
        configure_stream(&server).unwrap();

        let mut buffer = Vec::new();
        let mut message_len = None;
        let start = Instant::now();
        while message_len.is_none() && start.elapsed() < Duration::from_secs(2) {
            message_len = read_message(&mut server, &mut buffer).expect("message should be read");
        }
        let message_len = message_len.expect("message should arrive");
        buffer.drain(..LENGTH_PREFIX_LEN + message_len);

        let error = read_message(&mut server, &mut buffer)
            .expect_err("a closed connection should be reported");
        assert!(format!("{error:#}").contains("closed the connection"));
    }

    #[test]
    fn connected_worker_stops_on_shutdown() {
        let (_client, mut server) = tcp_pair();
        configure_stream(&server).unwrap();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let (tx, rx) = mpsc::channel();

        let manager = &manager;
        thread::scope(|scope| {
            let worker = scope.spawn(move || connected_socket_worker(&mut server, manager, &rx));
            // Give the worker time to send its snapshots and start waiting for events.
            thread::sleep(Duration::from_millis(200));
            tx.send(Event::Shutdown).unwrap();

            let start = Instant::now();
            while !worker.is_finished() && start.elapsed() < Duration::from_secs(2) {
                thread::sleep(Duration::from_millis(10));
            }
            let stopped = worker.is_finished();
            // Make sure the worker exits even if it ignored the shutdown, so the test can't hang.
            drop(tx);
            assert!(stopped, "worker should stop after Shutdown");
            worker
                .join()
                .unwrap()
                .expect("shutdown should be a graceful exit");
        });
    }

    #[test]
    fn reconnect_wait_lasts_the_full_period_while_events_arrive() {
        let (tx, rx) = mpsc::channel();
        for _ in 0..100 {
            tx.send(Event::NodeListUpdated).unwrap();
        }

        let period = Duration::from_millis(200);
        let start = Instant::now();
        assert!(discard_events_until(&rx, start + period));
        assert!(start.elapsed() >= period);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

        tx.send(Event::NodeListUpdated).unwrap();
        tx.send(Event::Shutdown).unwrap();
        assert!(!discard_events_until(&rx, Instant::now() + period));
    }

    #[test]
    fn telemetry_delta_contains_only_the_latest_update_per_field() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        clock::set_now(Timestamp::from_second(100).unwrap());

        let mut state = ConnectionState::new();
        for (second, raw) in [(1, 196), (2, 197), (3, 198)] {
            handle_event(
                &mut server,
                &manager,
                field_update(
                    &manager,
                    10,
                    Timestamp::from_second(second).unwrap(),
                    payloads::CanDataValue::UInt16(raw),
                    FieldUpdateSource::TelemetryUpdate,
                ),
                &mut state,
            )
            .unwrap();
        }
        let mut buffer = Vec::new();
        assert_eq!(
            read_message(&mut client, &mut buffer).unwrap(),
            None,
            "telemetry updates must not be sent one by one"
        );

        send_telemetry_delta(&mut server, &manager, &mut state).unwrap();

        let message = read_json_message(&mut client);
        assert_eq!(message["type"], "telemetry_delta");
        assert_eq!(message["content"]["sequence"], 0);
        assert_eq!(message["content"]["timestamp"], 100_000);
        let telemetry = message["content"]["nodes"][0]["telemetry"]
            .as_array()
            .unwrap();
        assert_eq!(telemetry.len(), 1);
        assert_eq!(telemetry[0]["raw"], 198);
        assert_eq!(telemetry[0]["timestamp"], 3_000);

        // Nothing is left to send.
        send_telemetry_delta(&mut server, &manager, &mut state).unwrap();
        assert_eq!(read_message(&mut client, &mut buffer).unwrap(), None);
    }

    #[test]
    fn telemetry_messages_are_numbered_consecutively() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let push_update = |server: &mut TcpStream, state: &mut ConnectionState| {
            let update = field_update(
                &manager,
                10,
                Timestamp::UNIX_EPOCH,
                payloads::CanDataValue::UInt16(198),
                FieldUpdateSource::TelemetryUpdate,
            );
            handle_event(server, &manager, update, state).unwrap();
        };

        let mut state = ConnectionState::new();
        send_telemetry_message(&mut server, &manager, &mut state).unwrap();
        push_update(&mut server, &mut state);
        send_telemetry_delta(&mut server, &manager, &mut state).unwrap();
        // A flush with nothing pending sends nothing and doesn't use up a number.
        send_telemetry_delta(&mut server, &manager, &mut state).unwrap();
        handle_command(
            &mut server,
            &manager,
            br#"{"type":"get_telemetry","content":{}}"#,
            &mut state,
        )
        .unwrap();
        push_update(&mut server, &mut state);
        send_telemetry_delta(&mut server, &manager, &mut state).unwrap();

        let mut buffer = Vec::new();
        let mut received = Vec::new();
        let start = Instant::now();
        while received.len() < 4 && start.elapsed() < Duration::from_secs(2) {
            match read_message(&mut client, &mut buffer).unwrap() {
                Some(len) => {
                    let message: serde_json::Value =
                        serde_json::from_slice(&buffer[LENGTH_PREFIX_LEN..LENGTH_PREFIX_LEN + len])
                            .unwrap();
                    buffer.drain(..LENGTH_PREFIX_LEN + len);
                    received.push((
                        message["type"].as_str().unwrap().to_owned(),
                        message["content"]["sequence"].as_u64().unwrap(),
                    ));
                }
                None => thread::sleep(Duration::from_millis(5)),
            }
        }
        assert_eq!(
            received,
            [
                ("telemetry".to_owned(), 0),
                ("telemetry_delta".to_owned(), 1),
                ("telemetry".to_owned(), 2),
                ("telemetry_delta".to_owned(), 3),
            ]
        );
    }

    #[test]
    fn telemetry_delta_flush_deadline_is_not_postponed_by_new_updates() {
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let update = |raw| match field_update(
            &manager,
            10,
            Timestamp::UNIX_EPOCH,
            payloads::CanDataValue::UInt16(raw),
            FieldUpdateSource::TelemetryUpdate,
        ) {
            Event::FieldUpdated(update) => update,
            _ => unreachable!(),
        };

        let mut deltas = TelemetryDeltaBuffer::default();
        let start = Instant::now();
        assert_eq!(deltas.time_until_flush(start), None);

        deltas.push(update(1), start);
        deltas.push(update(2), start + Duration::from_millis(40));
        assert!(!deltas.is_due(start + Duration::from_millis(49)));
        assert!(deltas.is_due(start + TELEMETRY_DELTA_INTERVAL));

        assert_eq!(deltas.take().len(), 1);
        assert_eq!(deltas.time_until_flush(start), None);
    }

    #[test]
    fn get_telemetry_clears_pending_deltas() {
        let (mut client, mut server) = tcp_pair();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);

        let mut state = ConnectionState::new();
        handle_event(
            &mut server,
            &manager,
            field_update(
                &manager,
                10,
                Timestamp::UNIX_EPOCH,
                payloads::CanDataValue::UInt16(198),
                FieldUpdateSource::TelemetryUpdate,
            ),
            &mut state,
        )
        .unwrap();
        handle_command(
            &mut server,
            &manager,
            br#"{"type":"get_telemetry","content":{}}"#,
            &mut state,
        )
        .unwrap();
        assert_eq!(read_json_message(&mut client)["type"], "telemetry");

        send_telemetry_delta(&mut server, &manager, &mut state).unwrap();
        let mut buffer = Vec::new();
        assert_eq!(read_message(&mut client, &mut buffer).unwrap(), None);
    }

    #[test]
    fn connected_worker_sends_batched_telemetry_deltas() {
        let (mut client, mut server) = tcp_pair();
        configure_stream(&server).unwrap();
        let dispatcher = EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, test_mapping());
        register_test_node(&manager);
        let (tx, rx) = mpsc::channel();

        let manager = &manager;
        thread::scope(|scope| {
            let worker = scope.spawn(move || connected_socket_worker(&mut server, manager, &rx));
            // Let the worker send its snapshots and start waiting for events.
            thread::sleep(Duration::from_millis(200));
            for raw in [196, 197, 198] {
                tx.send(field_update(
                    manager,
                    10,
                    Timestamp::UNIX_EPOCH,
                    payloads::CanDataValue::UInt16(raw),
                    FieldUpdateSource::TelemetryUpdate,
                ))
                .unwrap();
            }

            let mut buffer = Vec::new();
            let mut message_types = Vec::new();
            let mut delta = None;
            let start = Instant::now();
            while delta.is_none() && start.elapsed() < Duration::from_secs(2) {
                match read_message(&mut client, &mut buffer).unwrap() {
                    Some(len) => {
                        let message: serde_json::Value = serde_json::from_slice(
                            &buffer[LENGTH_PREFIX_LEN..LENGTH_PREFIX_LEN + len],
                        )
                        .unwrap();
                        buffer.drain(..LENGTH_PREFIX_LEN + len);
                        message_types.push(message["type"].as_str().unwrap().to_owned());
                        if message["type"] == "telemetry_delta" {
                            delta = Some(message);
                        }
                    }
                    None => thread::sleep(Duration::from_millis(5)),
                }
            }

            drop(tx);
            worker.join().unwrap().unwrap();
            assert_eq!(
                message_types[..3],
                ["nodes", "telemetry", "parameters"],
                "a new connection starts with full snapshots"
            );
            let delta = delta.expect("a telemetry_delta should arrive");
            let telemetry = delta["content"]["nodes"][0]["telemetry"]
                .as_array()
                .unwrap();
            assert_eq!(telemetry.len(), 1);
            assert_eq!(telemetry[0]["raw"], 198);
        });
    }

    /// A field update event for a field of the node registered by `register_test_node`.
    fn field_update(
        manager: &NodeManager<'_>,
        field_id: u8,
        timestamp: Timestamp,
        value: payloads::CanDataValue,
        source: FieldUpdateSource,
    ) -> Event {
        let field = manager
            .field_descriptor(crate::nodes::FieldKey {
                node_id: 5,
                field_id,
            })
            .expect("field should be registered");
        Event::FieldUpdated(std::sync::Arc::new(crate::nodes::FieldUpdate {
            field,
            timestamp,
            value,
            source,
            changed_by: None,
        }))
    }

    fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_nonblocking(true).unwrap();
        let (server, _) = listener.accept().unwrap();
        (client, server)
    }

    fn read_json_message(stream: &mut TcpStream) -> serde_json::Value {
        let mut length = [0; LENGTH_PREFIX_LEN];
        stream
            .read_exact(&mut length)
            .expect("a message should have arrived");
        let mut body = vec![0; u32::from_be_bytes(length) as usize];
        stream
            .read_exact(&mut body)
            .expect("message should be complete");
        serde_json::from_slice(&body).expect("body should be JSON")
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
"##,
        )
        .expect("mapping should parse")
    }

    fn register_test_node(manager: &NodeManager<'_>) {
        let msg_id = CanMessageId::new()
            .with_sender_id(5)
            .with_receiver_id(liquidcan::NODE_ID_SERVER);

        manager
            .handle_node_info_announcement(
                msg_id,
                payloads::NodeInfoResPayload {
                    tel_count: 1,
                    par_count: 1,
                    firmware_hash: 0,
                    liquid_hash: 0,
                    device_name: payloads::CanString::<53>::try_from("ECU").unwrap(),
                },
            )
            .unwrap();

        manager
            .handle_field_registration(
                msg_id,
                payloads::FieldRegistrationPayload {
                    field_id: 10,
                    field_type: payloads::CanDataType::UInt16,
                    field_name: payloads::CanString::<61>::try_from("pressure_adc").unwrap(),
                },
                true,
            )
            .unwrap();

        manager
            .handle_field_registration(
                msg_id,
                payloads::FieldRegistrationPayload {
                    field_id: 20,
                    field_type: payloads::CanDataType::UInt8,
                    field_name: payloads::CanString::<61>::try_from("valve_raw").unwrap(),
                },
                false,
            )
            .unwrap();

        let field_ids: &[u8] = &[10];
        manager
            .handle_telemetry_group_definition(
                msg_id,
                payloads::TelemetryGroupDefinitionPayload {
                    group_id: 1,
                    field_ids: (field_ids).try_into().unwrap(),
                },
            )
            .expect("TODO: panic message");
    }

    fn insert_field_value(manager: &NodeManager<'_>, field_id: u8, value: payloads::CanDataValue) {
        let msg_id = CanMessageId::new()
            .with_sender_id(5)
            .with_receiver_id(liquidcan::NODE_ID_SERVER);
        manager
            .handle_field_get_res(
                msg_id,
                payloads::FieldGetResPayload {
                    field_id,
                    field_status: payloads::FieldStatus::Ok,
                    value,
                },
            )
            .unwrap();
    }
}
