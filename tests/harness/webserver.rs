use std::{
    io::{ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

/// Long enough for a slow CI runner; tests don't wait this long unless they fail.
const TIMEOUT: Duration = Duration::from_secs(20);

/// The webserver's side of the socket, implemented from `src/socket/PROTOCOL.md` and
/// deliberately not with FerroFlow's own code.
pub struct Webserver {
    listener: TcpListener,
}

impl Webserver {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self { listener }
    }

    pub fn port(&self) -> u16 {
        self.listener.local_addr().unwrap().port()
    }

    /// Waits for FerroFlow to connect.
    pub fn accept(&self) -> Connection {
        let start = Instant::now();
        while start.elapsed() < TIMEOUT {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    stream
                        .set_read_timeout(Some(Duration::from_millis(50)))
                        .unwrap();
                    return Connection {
                        stream,
                        buffer: Vec::new(),
                    };
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("failed to accept a connection: {error}"),
            }
        }
        panic!("FerroFlow did not connect to the webserver");
    }
}

pub struct Connection {
    stream: TcpStream,
    buffer: Vec<u8>,
}

impl Connection {
    pub fn send(&mut self, message_type: &str, content: Value) {
        let body = json!({ "type": message_type, "content": content }).to_string();
        let mut frame = (body.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(body.as_bytes());
        self.stream.write_all(&frame).unwrap();
    }

    /// Returns the next message as its type and content.
    pub fn next_message(&mut self) -> (String, Value) {
        self.next_message_until(Instant::now() + TIMEOUT)
            .expect("a message should arrive")
    }

    /// Skips messages until one of the given type satisfies `condition`, and returns its content.
    pub fn wait_for(
        &mut self,
        message_type: &str,
        description: &str,
        condition: impl Fn(&Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + TIMEOUT;
        let mut last_of_type = None;
        while let Some((received_type, content)) = self.next_message_until(deadline) {
            if received_type != message_type {
                continue;
            }
            if condition(&content) {
                return content;
            }
            last_of_type = Some(content);
        }
        panic!(
            "no `{message_type}` message with {description} arrived; the last one was {last_of_type:#?}"
        );
    }

    fn next_message_until(&mut self, deadline: Instant) -> Option<(String, Value)> {
        while Instant::now() < deadline {
            if let Some(prefix) = self.buffer.first_chunk::<4>() {
                let end = 4 + u32::from_be_bytes(*prefix) as usize;
                if self.buffer.len() >= end {
                    let mut message: Value = serde_json::from_slice(&self.buffer[4..end])
                        .expect("messages should be valid JSON");
                    self.buffer.drain(..end);
                    let message_type = message["type"].as_str().unwrap().to_owned();
                    return Some((message_type, message["content"].take()));
                }
            }

            let mut chunk = [0; 4096];
            match self.stream.read(&mut chunk) {
                Ok(0) => panic!("FerroFlow closed the connection"),
                Ok(len) => self.buffer.extend_from_slice(&chunk[..len]),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(error) => panic!("failed to read from FerroFlow: {error}"),
            }
        }
        None
    }
}
