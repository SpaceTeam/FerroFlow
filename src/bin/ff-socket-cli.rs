use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::mpsc::{self, TryRecvError},
    thread,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

const DEFAULT_ADDR: &str = "127.0.0.1:8080";
/// Every message starts with its length as a big-endian `u32`.
const LENGTH_PREFIX_LEN: usize = 4;
const POLL_PERIOD: Duration = Duration::from_millis(50);

fn main() -> Result<()> {
    let addr = parse_addr()?;
    let listener = TcpListener::bind(addr).with_context(|| format!("failed to bind {addr}"))?;
    listener.set_nonblocking(true)?;

    println!("FerroFlow socket CLI listening on {addr}");
    print_help();

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || stdin_thread(tx));

    loop {
        match wait_for_connection(&listener, &rx)? {
            WaitResult::Connected(stream) => {
                println!("connected: {}", stream.peer_addr()?);
                match connection_loop(stream, &rx)? {
                    ConnectionResult::Disconnected => {
                        println!("disconnected; waiting for FerroFlow to reconnect");
                    }
                    ConnectionResult::Quit => return Ok(()),
                }
            }
            WaitResult::Quit => return Ok(()),
        }
    }
}

fn parse_addr() -> Result<SocketAddr> {
    let mut args = std::env::args().skip(1);
    let mut addr = DEFAULT_ADDR.to_string();

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-a" | "--addr" => {
                addr = args
                    .next()
                    .with_context(|| format!("{arg} requires an address"))?;
            }
            "-h" | "--help" => {
                println!("Usage: cargo run --bin ff-socket-cli -- [--addr 127.0.0.1:8080]");
                std::process::exit(0);
            }
            other => addr = other.to_string(),
        }
    }

    addr.parse()
        .with_context(|| format!("invalid socket address {addr}"))
}

fn stdin_thread(tx: mpsc::Sender<CliCommand>) {
    let stdin = io::stdin();
    loop {
        print!("ff> ");
        let _ = io::stdout().flush();

        let mut line = String::new();
        match stdin.read_line(&mut line) {
            Ok(0) => {
                let _ = tx.send(CliCommand::Quit);
                return;
            }
            Ok(_) => match parse_command(line.trim()) {
                Ok(Some(command)) => {
                    if tx.send(command).is_err() {
                        return;
                    }
                }
                Ok(None) => {}
                Err(error) => eprintln!("command error: {error:#}"),
            },
            Err(error) => {
                eprintln!("stdin error: {error}");
                let _ = tx.send(CliCommand::Quit);
                return;
            }
        }
    }
}

fn parse_command(line: &str) -> Result<Option<CliCommand>> {
    let mut parts = line.split_whitespace();
    let Some(command) = parts.next() else {
        return Ok(None);
    };

    match command {
        "help" | "h" | "?" => Ok(Some(CliCommand::Help)),
        "quit" | "q" | "exit" => Ok(Some(CliCommand::Quit)),
        "nodes" | "get-nodes" => Ok(Some(CliCommand::Send(json!({
            "type": "get_nodes",
            "content": {}
        })))),
        "telemetry" | "get-telemetry" => Ok(Some(CliCommand::Send(json!({
            "type": "get_telemetry",
            "content": {}
        })))),
        "parameters" | "get-parameters" => Ok(Some(CliCommand::Send(json!({
            "type": "get_parameters",
            "content": {}
        })))),
        "get-mapped" => {
            let name = next_arg(&mut parts, "mapped field name")?;
            Ok(Some(CliCommand::Send(json!({
                "type": "request_field",
                "content": {
                    "field": field_reference("mapped", name)
                }
            }))))
        }
        "get-raw" => {
            let field_name = raw_field_name(&mut parts)?;
            Ok(Some(CliCommand::Send(json!({
                "type": "request_field",
                "content": {
                    "field": field_reference("raw", &field_name)
                }
            }))))
        }
        "set-mapped" => {
            let name = next_arg(&mut parts, "mapped parameter name")?;
            let value = next_arg(&mut parts, "numeric value")?
                .parse::<f64>()
                .with_context(|| "mapped parameter value must be numeric")?;
            Ok(Some(CliCommand::Send(json!({
                "type": "set_parameter",
                "content": {
                    "field": field_reference("mapped", name),
                    "value": value
                }
            }))))
        }
        "set-raw" => {
            let field_name = raw_field_name(&mut parts)?;
            let value_text = parts.collect::<Vec<_>>().join(" ");
            if value_text.is_empty() {
                bail!("missing JSON value");
            }
            let value = serde_json::from_str::<Value>(&value_text)
                .with_context(|| "raw parameter value must be valid JSON")?;
            Ok(Some(CliCommand::Send(json!({
                "type": "set_parameter",
                "content": {
                    "field": field_reference("raw", &field_name),
                    "value": value
                }
            }))))
        }
        "send-json" | "send" => {
            let message = line.strip_prefix(command).unwrap_or_default().trim_start();
            if message.is_empty() {
                bail!("missing JSON message");
            }
            Ok(Some(CliCommand::Send(
                serde_json::from_str(message).with_context(|| "invalid JSON message")?,
            )))
        }
        other => bail!("unknown command {other}; type 'help'"),
    }
}

/// A protocol field reference; `value_type` is "mapped" or "raw".
fn field_reference(value_type: &str, field_name: &str) -> Value {
    json!({
        "value_type": value_type,
        "field_name": field_name
    })
}

/// Reads `<node> <field>` and returns the qualified raw name `node:field`.
fn raw_field_name<'a>(parts: &mut impl Iterator<Item = &'a str>) -> Result<String> {
    let node_name = next_arg(parts, "node name")?;
    let field_name = next_arg(parts, "raw field name")?;
    Ok(format!("{node_name}:{field_name}"))
}

fn next_arg<'a>(
    parts: &mut impl Iterator<Item = &'a str>,
    description: &'static str,
) -> Result<&'a str> {
    parts
        .next()
        .with_context(|| format!("missing {description}"))
}

fn wait_for_connection(
    listener: &TcpListener,
    rx: &mpsc::Receiver<CliCommand>,
) -> Result<WaitResult> {
    loop {
        match listener.accept() {
            Ok((stream, _)) => return Ok(WaitResult::Connected(stream)),
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => return Err(error).with_context(|| "failed to accept connection"),
        }

        match rx.try_recv() {
            Ok(CliCommand::Quit) => return Ok(WaitResult::Quit),
            Ok(CliCommand::Help) => print_help(),
            Ok(CliCommand::Send(_)) => {
                eprintln!("not connected yet; command was ignored");
            }
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => return Ok(WaitResult::Quit),
        }

        thread::sleep(POLL_PERIOD);
    }
}

fn connection_loop(
    mut stream: TcpStream,
    rx: &mpsc::Receiver<CliCommand>,
) -> Result<ConnectionResult> {
    stream.set_nonblocking(true)?;
    let mut buffer = Vec::new();

    loop {
        match read_messages(&mut stream, &mut buffer)? {
            ReadState::Open(messages) => {
                for message in messages {
                    print_received_message(&message);
                }
            }
            ReadState::Closed => return Ok(ConnectionResult::Disconnected),
        }

        loop {
            match rx.try_recv() {
                Ok(CliCommand::Send(message)) => {
                    send_message(&mut stream, &message)?;
                    println!("<- {}", compact_json(&message));
                }
                Ok(CliCommand::Help) => print_help(),
                Ok(CliCommand::Quit) => return Ok(ConnectionResult::Quit),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return Ok(ConnectionResult::Quit),
            }
        }

        thread::sleep(POLL_PERIOD);
    }
}

fn read_messages(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> Result<ReadState> {
    let mut scratch = [0_u8; 4096];
    loop {
        match stream.read(&mut scratch) {
            Ok(0) => return Ok(ReadState::Closed),
            Ok(bytes_read) => buffer.extend_from_slice(&scratch[..bytes_read]),
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == ErrorKind::WouldBlock => break,
            Err(error) => return Err(error).with_context(|| "failed to read socket"),
        }
    }

    let mut messages = Vec::new();
    while buffer.len() >= LENGTH_PREFIX_LEN {
        let prefix: [u8; LENGTH_PREFIX_LEN] = buffer[..LENGTH_PREFIX_LEN].try_into().unwrap();
        let len = u32::from_be_bytes(prefix) as usize;
        if buffer.len() < LENGTH_PREFIX_LEN + len {
            break;
        }

        messages.push(buffer[LENGTH_PREFIX_LEN..LENGTH_PREFIX_LEN + len].to_vec());
        buffer.drain(..LENGTH_PREFIX_LEN + len);
    }

    Ok(ReadState::Open(messages))
}

fn send_message(stream: &mut TcpStream, message: &Value) -> Result<()> {
    let payload = serde_json::to_vec(message)?;
    let len = u32::try_from(payload.len())
        .with_context(|| format!("message too large: {} bytes", payload.len()))?;

    let mut frame = len.to_be_bytes().to_vec();
    frame.extend_from_slice(&payload);
    stream.write_all(&frame)?;
    Ok(())
}

fn print_received_message(message: &[u8]) {
    match serde_json::from_slice::<Value>(message) {
        Ok(value) => println!("-> {}", pretty_json(&value)),
        Err(error) => {
            println!("-> <invalid json: {error}>");
            println!("{}", String::from_utf8_lossy(message));
        }
    }
}

fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn compact_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| value.to_string())
}

fn print_help() {
    println!(
        r#"commands:
  nodes                         request current nodes
  telemetry                     request full telemetry snapshot
  parameters                    request all cached parameter values
  get-mapped <name>             request a field value by mapped name
  get-raw <node> <field>        request a field value by device name + raw field name
  set-mapped <name> <value>     set mapped parameter using a numeric mapped value
  set-raw <node> <field> <json> set raw parameter using a JSON value
  send-json <json>              send a complete protocol message
  help                          show this help
  quit                          exit
"#
    );
}

enum CliCommand {
    Send(Value),
    Help,
    Quit,
}

enum WaitResult {
    Connected(TcpStream),
    Quit,
}

enum ConnectionResult {
    Disconnected,
    Quit,
}

enum ReadState {
    Open(Vec<Vec<u8>>),
    Closed,
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use std::net::{TcpListener, TcpStream};

    use super::{
        CliCommand, LENGTH_PREFIX_LEN, ReadState, parse_command, read_messages, send_message,
    };

    fn sent_message(line: &str) -> Value {
        match parse_command(line).expect("command should parse") {
            Some(CliCommand::Send(message)) => message,
            _ => panic!("command should send a message"),
        }
    }

    #[test]
    fn messages_round_trip_with_a_four_byte_length_prefix() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut sender = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut receiver, _) = listener.accept().unwrap();
        receiver.set_nonblocking(true).unwrap();

        let message = json!({ "type": "get_nodes", "content": { "text": "x".repeat(70_000) } });
        send_message(&mut sender, &message).unwrap();

        // The frame starts with the body length as a 4-byte big-endian integer.
        let body_len = serde_json::to_vec(&message).unwrap().len() as u32;
        let mut prefix = [0_u8; LENGTH_PREFIX_LEN];
        let start = std::time::Instant::now();
        while receiver.peek(&mut prefix).unwrap_or(0) < LENGTH_PREFIX_LEN {
            assert!(
                start.elapsed() < std::time::Duration::from_secs(5),
                "no data arrived"
            );
        }
        assert_eq!(prefix, body_len.to_be_bytes());

        let mut buffer = Vec::new();
        let mut received = Vec::new();
        let start = std::time::Instant::now();
        while received.is_empty() && start.elapsed() < std::time::Duration::from_secs(5) {
            match read_messages(&mut receiver, &mut buffer).unwrap() {
                ReadState::Open(messages) => received = messages,
                ReadState::Closed => panic!("connection closed"),
            }
        }
        assert_eq!(received.len(), 1);
        let body: Value = serde_json::from_slice(&received[0]).unwrap();
        assert_eq!(body, message);
    }

    // These must match the message shapes in src/socket/PROTOCOL.md.
    #[test]
    fn snapshot_commands_use_the_protocol_message_types() {
        assert_eq!(
            sent_message("telemetry"),
            json!({ "type": "get_telemetry", "content": {} })
        );
        assert_eq!(
            sent_message("parameters"),
            json!({ "type": "get_parameters", "content": {} })
        );
    }

    #[test]
    fn field_commands_use_the_protocol_field_reference_format() {
        assert_eq!(
            sent_message("get-mapped tank_pressure"),
            json!({
                "type": "request_field",
                "content": { "field": { "value_type": "mapped", "field_name": "tank_pressure" } }
            })
        );
        assert_eq!(
            sent_message("get-raw ECU pressure_adc"),
            json!({
                "type": "request_field",
                "content": { "field": { "value_type": "raw", "field_name": "ECU:pressure_adc" } }
            })
        );
        assert_eq!(
            sent_message("set-mapped valve_opening 60"),
            json!({
                "type": "set_parameter",
                "content": {
                    "field": { "value_type": "mapped", "field_name": "valve_opening" },
                    "value": 60.0
                }
            })
        );
        assert_eq!(
            sent_message("set-raw ECU valve_raw 100"),
            json!({
                "type": "set_parameter",
                "content": {
                    "field": { "value_type": "raw", "field_name": "ECU:valve_raw" },
                    "value": 100
                }
            })
        );
    }
}
