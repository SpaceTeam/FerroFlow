use std::{
    sync::mpsc::{self, RecvTimeoutError},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, ensure};
use jiff::Timestamp;
use liquidcan::{CanMessage, CanMessageId, payloads::HeartbeatPayload};

use crate::{
    common::clock,
    config::HeartbeatConfig,
    events::{self, EventKind},
};

use super::can_node::CanNode;
use super::node_manager::NodeManager;

pub fn spawn_heartbeat_thread<'a>(
    node_manager: &'a NodeManager<'a>,
    heartbeat_config: &'a HeartbeatConfig,
    event_dispatcher: &'a events::EventDispatcher,
    scope: &'a std::thread::Scope<'a, '_>,
) {
    let (tx, rx) = mpsc::channel::<events::Event>();
    let events = vec![EventKind::Shutdown];

    event_dispatcher.subscribe(tx, events, "Heartbeat thread");

    scope.spawn(move || {
        if let Err(error) =
            dispatch_heartbeat_requests(node_manager, event_dispatcher, heartbeat_config)
        {
            eprintln!("Error dispatching heartbeat requests: {error:#}");
        }

        let period_duration = Duration::from_secs(heartbeat_config.period as u64);

        let mut next_heartbeat_at = Instant::now() + period_duration;

        loop {
            match rx.recv_timeout(next_heartbeat_at - Instant::now()) {
                Ok(events::Event::Shutdown) => break,
                Err(RecvTimeoutError::Timeout) => {
                    if let Err(error) = dispatch_heartbeat_requests(
                        node_manager,
                        event_dispatcher,
                        heartbeat_config,
                    ) {
                        eprintln!("Error dispatching heartbeat requests: {error:#}");
                    }
                    next_heartbeat_at = Instant::now() + period_duration;
                }
                Err(RecvTimeoutError::Disconnected) => break,
                Ok(_) => {}
            }
        }
    });
}

pub fn handle_heartbeat_res(
    node_manager: &NodeManager,
    can_msg_id: CanMessageId,
    payload: HeartbeatPayload,
) -> Result<()> {
    let timestamp = clock::now();
    let node_id = can_msg_id.sender_id();

    let node = node_manager.get_nodes().get(&node_id).with_context(|| {
        format!(
            "received heartbeat response for node {} but it is not registered",
            node_id
        )
    })?;

    // Only accept heartbeat answers that belong to an earlier request.
    let latest_sent = *node
        .latest_heartbeat_sent
        .read()
        .map_err(|error| anyhow!("RwLock was poisoned: {}", error))?;
    let answers_a_request = latest_sent.is_some_and(|(_, latest_request)| {
        payload.counter > 0 && payload.counter - 1 <= latest_request
    });
    ensure!(
        answers_a_request,
        "node {node_id} ({}) sent a heartbeat answer ({}) that doesn't belong to any request",
        node.registration_info.device_name,
        payload.counter
    );

    let mut latest_heartbeat = node
        .latest_heartbeat_received
        .write()
        .map_err(|error| anyhow!("RwLock was poisoned: {}", error))?;
    // Each request is answered once. The same answer arriving twice almost certainly means two
    // boards are using this node ID. Not every such case shows up here: identical answers sent at
    // exactly the same time merge into one frame on the bus.
    let answered_twice = latest_heartbeat.is_some_and(|(_, counter)| counter == payload.counter);
    *latest_heartbeat = Some((timestamp, payload.counter));
    drop(latest_heartbeat);

    if answered_twice && node.duplicate_heartbeat_report_due(Instant::now()) {
        let message = format!(
            "node {node_id} ({}) sent the same heartbeat answer ({}) twice; two boards may be \
             using node ID {node_id}",
            node.registration_info.device_name, payload.counter
        );
        return Err(node_manager.report_node_error(node_id, None, message));
    }

    Ok(())
}

fn dispatch_heartbeat_requests(
    node_manager: &NodeManager,
    event_dispatcher: &events::EventDispatcher,
    heartbeat_config: &HeartbeatConfig,
) -> Result<()> {
    let now = clock::now();
    let mut expired_nodes = Vec::new();

    for node_entry in node_manager.get_nodes().iter() {
        let node_id = *node_entry.key();
        let latest_heartbeat_received = node_entry
            .latest_heartbeat_received
            .read()
            .map_err(|error| anyhow!("RwLock was poisoned: {}", error))?
            .to_owned();

        let mut latest_heartbeat_sent = node_entry
            .latest_heartbeat_sent
            .write()
            .map_err(|error| anyhow!("RwLock was poisoned: {}", error))?;
        let latest_sent = latest_heartbeat_sent.to_owned();

        let unanswered_heartbeats =
            unanswered_heartbeat_count(latest_sent, latest_heartbeat_received);

        if unanswered_heartbeats >= heartbeat_config.max_unanswered {
            expired_nodes.push(node_id);
            continue;
        }

        if !heartbeat_is_due(now, latest_sent, unanswered_heartbeats, heartbeat_config) {
            continue;
        }

        let next_heartbeat = latest_heartbeat_sent
            .map(|(_, counter)| counter + 1)
            .unwrap_or(0);

        *latest_heartbeat_sent = Some((now, next_heartbeat));

        event_dispatcher.dispatch(events::Event::SendCanMessage {
            receiver_node_id: node_id,
            message: CanMessage::HeartbeatReq {
                payload: HeartbeatPayload {
                    counter: next_heartbeat,
                },
            },
        });
    }

    for node_id in expired_nodes {
        node_manager.remove_unresponsive_node(node_id, heartbeat_config.max_unanswered);
    }

    Ok(())
}

/// How often a node answering heartbeat requests twice is reported, at most.
const DUPLICATE_HEARTBEAT_REPORT_INTERVAL: Duration = Duration::from_secs(10);

impl CanNode {
    /// Whether a duplicate heartbeat answer of this node should be reported now, at most once per
    /// `DUPLICATE_HEARTBEAT_REPORT_INTERVAL`. Records the report if so.
    fn duplicate_heartbeat_report_due(&self, now: Instant) -> bool {
        let Ok(mut last_report) = self.last_duplicate_heartbeat_report.lock() else {
            return false;
        };
        if last_report
            .is_some_and(|last| now.duration_since(last) < DUPLICATE_HEARTBEAT_REPORT_INTERVAL)
        {
            return false;
        }
        *last_report = Some(now);
        true
    }

    /// The number of heartbeat requests this node hasn't answered yet.
    pub(super) fn unanswered_heartbeats(&self) -> u32 {
        let latest_sent = self.latest_heartbeat_sent.read().map_or(None, |sent| *sent);
        let latest_received = self
            .latest_heartbeat_received
            .read()
            .map_or(None, |received| *received);
        unanswered_heartbeat_count(latest_sent, latest_received)
    }
}

fn heartbeat_is_due(
    now: Timestamp,
    latest_sent: Option<(Timestamp, u32)>,
    unanswered_heartbeats: u32,
    heartbeat_config: &HeartbeatConfig,
) -> bool {
    let Some((latest_sent_at, _)) = latest_sent else {
        return true;
    };

    let elapsed = Duration::try_from(now.duration_since(latest_sent_at)).unwrap_or_default();

    elapsed >= interval_after_unanswered(heartbeat_config, unanswered_heartbeats)
}

fn unanswered_heartbeat_count(
    latest_sent: Option<(Timestamp, u32)>,
    latest_received: Option<(Timestamp, u32)>,
) -> u32 {
    let Some((_, sent_counter)) = latest_sent else {
        return 0;
    };

    // Nodes respond to heartbeat requests with the counter incremented by 1. The subtraction
    // saturates because a request may be sent and answered between reading the two counters.
    let answered_up_to = latest_received.map_or(0, |(_, received_counter)| received_counter);
    sent_counter
        .saturating_add(1)
        .saturating_sub(answered_up_to)
}

pub fn interval_after_unanswered(
    heartbeat_config: &HeartbeatConfig,
    unanswered_heartbeats: u32,
) -> Duration {
    let multiplier = heartbeat_config
        .backoff_multiplier
        .saturating_pow(unanswered_heartbeats);
    let interval = heartbeat_config.period.saturating_mul(multiplier);

    Duration::from_secs(interval.min(heartbeat_config.max_period) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::mapping::Mapping;
    use jiff::SignedDuration;
    use liquidcan::payloads::NodeInfoResPayload;

    fn test_heartbeat_config() -> HeartbeatConfig {
        HeartbeatConfig {
            period: 1,
            backoff_multiplier: 2,
            max_period: 60,
            max_unanswered: 3,
        }
    }

    fn register_test_node(manager: &NodeManager, node_id: u8) {
        let message_id = CanMessageId::new().with_sender_id(node_id);
        manager
            .handle_node_info_announcement(
                message_id,
                NodeInfoResPayload {
                    tel_count: 0,
                    par_count: 0,
                    firmware_hash: 0,
                    liquid_hash: 0,
                    device_name: "test-node".try_into().unwrap(),
                },
            )
            .expect("test node should register");
    }

    fn drain_heartbeat_counter(rx: &mpsc::Receiver<events::Event>) -> u32 {
        let event = rx
            .recv_timeout(Duration::from_millis(50))
            .expect("heartbeat request should be dispatched");

        let events::Event::SendCanMessage { message, .. } = event else {
            panic!("expected SendCanMessage event");
        };

        let CanMessage::HeartbeatReq { payload } = message else {
            panic!("expected heartbeat request");
        };

        payload.counter
    }

    fn make_latest_heartbeat_sent_old(manager: &NodeManager, node_id: u8, seconds: i64) {
        let node = manager
            .get_nodes()
            .get(&node_id)
            .expect("test node should exist");
        let mut latest_sent = node
            .latest_heartbeat_sent
            .write()
            .expect("heartbeat sent lock should not be poisoned");
        let Some((sent_at, _)) = latest_sent.as_mut() else {
            panic!("test node should have heartbeat sent state");
        };

        *sent_at = clock::now()
            .checked_sub(SignedDuration::from_secs(seconds))
            .unwrap();
    }

    #[test]
    fn unanswered_heartbeat_count_handles_unexpected_counters() {
        let at = Timestamp::UNIX_EPOCH;
        assert_eq!(unanswered_heartbeat_count(None, None), 0);
        assert_eq!(unanswered_heartbeat_count(Some((at, 0)), None), 1);
        assert_eq!(unanswered_heartbeat_count(Some((at, 4)), Some((at, 5))), 0);
        assert_eq!(unanswered_heartbeat_count(Some((at, 4)), Some((at, 3))), 2);
        // Counters that don't fit together must not overflow.
        assert_eq!(unanswered_heartbeat_count(Some((at, 4)), Some((at, 0))), 5);
        assert_eq!(unanswered_heartbeat_count(Some((at, 4)), Some((at, 9))), 0);
    }

    #[test]
    fn duplicate_heartbeat_answers_are_reported() {
        let dispatcher = events::EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager, 5);
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![events::EventKind::NodeError], "test-listener");
        let message_id = CanMessageId::new().with_sender_id(5);
        let config = test_heartbeat_config();

        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        handle_heartbeat_res(&manager, message_id, HeartbeatPayload { counter: 1 }).unwrap();
        make_latest_heartbeat_sent_old(&manager, 5, 1);
        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        handle_heartbeat_res(&manager, message_id, HeartbeatPayload { counter: 2 })
            .expect("a new answer is not a duplicate");
        let error = handle_heartbeat_res(&manager, message_id, HeartbeatPayload { counter: 2 })
            .expect_err("the same answer twice should be reported");
        assert!(
            format!("{error:#}").contains("two boards may be using node ID 5"),
            "{error:#}"
        );
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Ok(events::Event::NodeError {
                node_id: 5,
                field_id: None,
                ..
            })
        ));

        // Further duplicates within the report interval are not reported again.
        handle_heartbeat_res(&manager, message_id, HeartbeatPayload { counter: 2 }).unwrap();
        assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
    }

    #[test]
    fn duplicate_heartbeat_reports_are_rate_limited() {
        let dispatcher = events::EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager, 5);
        let node = manager.get_nodes().get(&5).unwrap();
        let start = Instant::now();

        assert!(node.duplicate_heartbeat_report_due(start));
        assert!(!node.duplicate_heartbeat_report_due(start + Duration::from_secs(1)));
        assert!(node.duplicate_heartbeat_report_due(start + DUPLICATE_HEARTBEAT_REPORT_INTERVAL));
    }

    #[test]
    fn heartbeat_config_caps_backoff_interval() {
        let config = HeartbeatConfig {
            period: 1,
            backoff_multiplier: 2,
            max_period: 5,
            max_unanswered: 3,
        };

        assert_eq!(
            interval_after_unanswered(&config, 0),
            Duration::from_secs(1)
        );
        assert_eq!(
            interval_after_unanswered(&config, 1),
            Duration::from_secs(2)
        );
        assert_eq!(
            interval_after_unanswered(&config, 2),
            Duration::from_secs(4)
        );
        assert_eq!(
            interval_after_unanswered(&config, 3),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn unanswered_heartbeats_backoff_and_eventually_evict_node() {
        let dispatcher = events::EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![events::EventKind::SendCanMessage], "test-listener");

        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager, 5);
        let (node_tx, node_rx) = mpsc::channel();
        dispatcher.subscribe(
            node_tx,
            vec![
                events::EventKind::NodeListUpdated,
                events::EventKind::NodeError,
            ],
            "node-listener",
        );

        let config = test_heartbeat_config();

        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert_eq!(drain_heartbeat_counter(&rx), 0);

        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());

        make_latest_heartbeat_sent_old(&manager, 5, 2);
        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert_eq!(drain_heartbeat_counter(&rx), 1);

        make_latest_heartbeat_sent_old(&manager, 5, 4);
        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert_eq!(drain_heartbeat_counter(&rx), 2);

        make_latest_heartbeat_sent_old(&manager, 5, 8);
        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
        assert!(manager.get_nodes().get(&5).is_none());

        // The webserver learns about the removal.
        assert!(matches!(
            node_rx.recv_timeout(Duration::from_millis(50)),
            Ok(events::Event::NodeListUpdated)
        ));
        match node_rx.recv_timeout(Duration::from_millis(50)) {
            Ok(events::Event::NodeError {
                node_id: 5,
                field_id: None,
                message,
            }) => assert!(message.contains("unanswered"), "{message}"),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn node_with_impossible_heartbeat_answers_is_removed() {
        let dispatcher = events::EventDispatcher::new();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager, 5);
        let config = test_heartbeat_config();
        let message_id = CanMessageId::new().with_sender_id(5);

        for _ in 0..config.max_unanswered {
            dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
            for counter in [0, 100, u32::MAX] {
                handle_heartbeat_res(&manager, message_id, HeartbeatPayload { counter })
                    .expect_err("the answer doesn't belong to any request");
            }
            make_latest_heartbeat_sent_old(&manager, 5, 60);
        }
        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();

        assert!(manager.get_nodes().get(&5).is_none());
    }

    #[test]
    fn node_that_registered_again_is_not_removed() {
        let dispatcher = events::EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager, 5);
        dispatcher.subscribe(
            tx,
            vec![
                events::EventKind::NodeListUpdated,
                events::EventKind::NodeError,
            ],
            "node-listener",
        );

        // The check runs on the node registered at the moment of removal; a freshly registered
        // node has no unanswered heartbeats.
        let removed = manager.remove_unresponsive_node(5, 1);

        assert!(!removed);
        assert!(manager.get_nodes().get(&5).is_some());
        assert!(rx.try_recv().is_err(), "nothing should be reported");
    }

    #[test]
    fn heartbeat_response_resets_unanswered_backoff() {
        let dispatcher = events::EventDispatcher::new();
        let (tx, rx) = mpsc::channel();
        dispatcher.subscribe(tx, vec![events::EventKind::SendCanMessage], "test-listener");

        let manager = NodeManager::new(&dispatcher, Mapping::default());
        register_test_node(&manager, 5);

        let config = test_heartbeat_config();

        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert_eq!(drain_heartbeat_counter(&rx), 0);

        let message_id = CanMessageId::new().with_sender_id(5);
        handle_heartbeat_res(&manager, message_id, HeartbeatPayload { counter: 1 }).unwrap();

        make_latest_heartbeat_sent_old(&manager, 5, 1);
        dispatch_heartbeat_requests(&manager, &dispatcher, &config).unwrap();
        assert_eq!(drain_heartbeat_counter(&rx), 1);
    }
}
