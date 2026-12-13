//! Events that are dispatched by one module and listened to by another.

use std::hash::Hash;
use std::sync::{RwLock, mpsc::Sender};

use crate::sequence::Sequence;
use liquidcan::{CanMessage, CanMessageId, payloads::CanDataValue};
use socketcan::CanAnyFrame;

#[derive(Clone, Debug)]
pub enum Event {
    CanMessageReceived {
        id: CanMessageId,
        message: CanMessage,
    },
    NodeFieldUpdated(crate::db::FieldLog, NodeFieldUpdateSource, CanDataValue),
    /// A problem with a node that operators should see, e.g. it rejected a parameter write.
    /// `field_id` is set when the problem concerns a single field.
    NodeError {
        node_id: u8,
        field_id: Option<u8>,
        message: String,
    },
    NodeListUpdated,
    Shutdown,
    #[allow(unused)]
    SendCanMessage {
        receiver_node_id: u8,
        message: CanMessage,
    },
    RelayCanMessage {
        from_interface: String,
        frame: CanAnyFrame,
    },
    StartSequence {
        seq: Sequence,
        abort_seq: Sequence,
    },
    PauseSequence,
    ResumeSequence,
    AbortSequence,
}

#[derive(Debug, Copy, Clone)]
pub enum NodeFieldUpdateSource {
    FieldGetRes,
    ParameterSetConfirmation,
    TelemetryUpdate,
}

#[derive(Debug, Hash, Eq, PartialEq)]
pub enum EventKind {
    CanMessageReceived,
    NodeFieldUpdated,
    NodeError,
    NodeListUpdated,
    Shutdown,
    SendCanMessage,
    RelayCanMessage,
    Sequence,
}

impl From<Event> for EventKind {
    fn from(value: Event) -> Self {
        match value {
            Event::CanMessageReceived { .. } => EventKind::CanMessageReceived,
            Event::NodeFieldUpdated(..) => EventKind::NodeFieldUpdated,
            Event::NodeError { .. } => EventKind::NodeError,
            Event::NodeListUpdated => EventKind::NodeListUpdated,
            Event::Shutdown => EventKind::Shutdown,
            Event::SendCanMessage { .. } => EventKind::SendCanMessage,
            Event::RelayCanMessage { .. } => EventKind::RelayCanMessage,
            Event::StartSequence { .. } => EventKind::Sequence,
            Event::PauseSequence => EventKind::Sequence,
            Event::ResumeSequence => EventKind::Sequence,
            Event::AbortSequence => EventKind::Sequence,
        }
    }
}

struct EventListener {
    debug_name: String,
    sender: Sender<Event>,
    subscribed_events: Vec<EventKind>,
}

pub struct EventDispatcher {
    listeners: RwLock<Vec<EventListener>>,
}

impl Default for EventDispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl EventDispatcher {
    pub fn new() -> Self {
        Self {
            listeners: RwLock::new(Vec::new()),
        }
    }

    pub fn subscribe(
        &self,
        listener: Sender<Event>,
        subscribed_events: Vec<EventKind>,
        debug_name: impl Into<String>,
    ) {
        self.listeners.write().unwrap().push(EventListener {
            debug_name: debug_name.into(),
            sender: listener,
            subscribed_events,
        });
    }

    pub fn dispatch(&self, event: Event) {
        for listener in self.listeners.read().unwrap().iter() {
            if !listener
                .subscribed_events
                .contains(&EventKind::from(event.clone()))
            {
                continue;
            }

            if let Err(e) = listener.sender.send(event.clone()) {
                eprintln!(
                    "Failed to send event to listener {}: {e}. Event content: {:#?}",
                    listener.debug_name, event
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Event, EventDispatcher, EventKind};
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn dispatch_only_notifies_subscribed_listeners() {
        let dispatcher = EventDispatcher::new();
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        let (can_tx, can_rx) = mpsc::channel();

        let shutdown_subscription = vec![EventKind::Shutdown];

        let can_subscription = vec![EventKind::CanMessageReceived];

        dispatcher.subscribe(shutdown_tx, shutdown_subscription, "shutdown-listener");
        dispatcher.subscribe(can_tx, can_subscription, "can-listener");

        dispatcher.dispatch(Event::Shutdown);

        let received = shutdown_rx
            .recv_timeout(Duration::from_millis(200))
            .expect("shutdown listener should receive Shutdown events");
        assert!(matches!(received, Event::Shutdown));

        let non_matching_result = can_rx.recv_timeout(Duration::from_millis(50));
        assert!(
            matches!(non_matching_result, Err(mpsc::RecvTimeoutError::Timeout)),
            "listener with non-matching subscription should not receive the event"
        );
    }

    #[test]
    fn dispatch_notifies_all_matching_listeners() {
        let dispatcher = EventDispatcher::new();
        let (listener_one_tx, listener_one_rx) = mpsc::channel();
        let (listener_two_tx, listener_two_rx) = mpsc::channel();

        let shutdown_subscription = vec![EventKind::Shutdown];

        let shutdown_subscription_two = vec![EventKind::Shutdown];

        dispatcher.subscribe(
            listener_one_tx,
            shutdown_subscription,
            "shutdown-listener-one",
        );
        dispatcher.subscribe(
            listener_two_tx,
            shutdown_subscription_two,
            "shutdown-listener-two",
        );

        dispatcher.dispatch(Event::Shutdown);

        let first_received = listener_one_rx
            .recv_timeout(Duration::from_millis(200))
            .expect("first listener should receive Shutdown events");
        assert!(matches!(first_received, Event::Shutdown));

        let second_received = listener_two_rx
            .recv_timeout(Duration::from_millis(200))
            .expect("second listener should receive Shutdown events");
        assert!(matches!(second_received, Event::Shutdown));
    }
}
