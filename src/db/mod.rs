//! Contains code for logging telemetry and parameters to postgres.

use anyhow::{Context, Result};
use diesel::prelude::*;
use std::{
    sync::mpsc::{self, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

pub use self::models::{DataType, FieldLog};
use crate::events::EventKind;
use crate::{
    db::timescale_schema::field_logs,
    events::{self, Event},
};

mod models;
mod schema;
mod timescale_schema;

/// A batch is flushed once it has this many rows.
const MAX_BATCH_SIZE: usize = 1000;
/// How long a row waits for its batch to fill up, at most.
const MAX_FLUSH_DELAY: Duration = Duration::from_millis(100);

pub fn spawn_logging_worker<'a>(
    database_url: String,
    event_dispatcher: &'a events::EventDispatcher,
    scope: &'a thread::Scope<'a, '_>,
) -> Result<()> {
    let mut conn =
        PgConnection::establish(&database_url).context("failed to connect to database")?;
    let (tx, rx) = mpsc::channel::<events::Event>();

    let events = vec![EventKind::Shutdown, EventKind::FieldUpdated];
    event_dispatcher.subscribe(tx, events, "Database logging thread");

    scope.spawn(move || {
        // Write to the db in batches for better performance
        let mut batch: Vec<FieldLog> = Vec::new();
        // The latest time at which the current batch should be flushd.
        let mut flush_at: Option<Instant> = None;

        loop {
            let event = match flush_at {
                Some(flush_at) => rx.recv_timeout(flush_at.duration_since(Instant::now())),
                None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
            };

            let shutdown = match event {
                Ok(Event::FieldUpdated(update)) => {
                    batch.push(FieldLog::from(update.as_ref()));
                    flush_at.get_or_insert_with(|| Instant::now() + MAX_FLUSH_DELAY);
                    false
                }
                Ok(Event::Shutdown) | Err(RecvTimeoutError::Disconnected) => true,
                // Ignore other events
                Ok(_) | Err(RecvTimeoutError::Timeout) => false,
            };

            let flush_due = flush_at.is_some_and(|flush_at| Instant::now() >= flush_at);
            // Rows are added one at a time, so this is true once per batch. After a failed flush the
            // batch is larger and waits for the next deadline instead of retrying on every event.
            let batch_full = batch.len() == MAX_BATCH_SIZE;
            if !batch.is_empty() && (shutdown || flush_due || batch_full) {
                if let Err(error) = flush_batch(&mut conn, &mut batch) {
                    eprintln!("Database logging worker error: {error:#}");
                }
                if batch.is_empty() {
                    flush_at = None;
                } else {
                    // We failed to flush, retry later
                    flush_at = Some(Instant::now() + MAX_FLUSH_DELAY);
                }
            }

            if shutdown {
                println!("Worker shutting down gracefully.");
                break;
            }
        }
    });

    Ok(())
}

fn flush_batch(conn: &mut PgConnection, batch: &mut Vec<FieldLog>) -> Result<()> {
    diesel::insert_into(field_logs::table)
        .values(&*batch)
        .execute(conn)
        .with_context(|| format!("failed to flush {} logs to the database", batch.len()))?;

    batch.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{thread, time::Duration};

    use diesel::{QueryDsl, RunQueryDsl, dsl::count_star};
    use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
    use jiff::Timestamp;
    use serde_json::json;
    use testcontainers::{
        GenericImage, ImageExt,
        core::{IntoContainerPort, WaitFor},
        runners::SyncRunner,
    };

    use super::*;
    use crate::nodes::{FieldKind, FieldUpdateSource};

    const MIGRATIONS: EmbeddedMigrations = embed_migrations!("./migrations");

    #[test]
    fn flush_batch_inserts_logs_into_timescaledb() {
        let (_container, database_url) = start_timescaledb_test_database();
        let mut conn = connect_with_retry(&database_url);
        // 2024-03-09T16:00:01.234Z
        let timestamp = Timestamp::from_millisecond(1_710_000_001_234).unwrap();
        let mut batch = vec![FieldLog {
            timestamp,
            node_id: 7,
            field_id: 11,
            field_name: "temperature".into(),
            field_value: json!(42),
            node_name: "ECU".into(),
            mapped_name: Some("tank_temperature".into()),
            field_kind: FieldKind::Telemetry,
            data_type: DataType::UInt16,
            source: FieldUpdateSource::TelemetryUpdate,
        }];

        flush_batch(&mut conn, &mut batch).expect("batch insert should succeed");

        assert!(batch.is_empty());

        let row_count = field_logs::table
            .select(count_star())
            .first::<i64>(&mut conn)
            .expect("row count query should succeed");

        assert_eq!(row_count, 1);

        // Postgres must see the same instant that was written...
        let stored_millis = field_logs::table
            .select(diesel::dsl::sql::<diesel::sql_types::BigInt>(
                "(extract(epoch from timestamp) * 1000)::bigint",
            ))
            .first::<i64>(&mut conn)
            .expect("timestamp query should succeed");
        assert_eq!(stored_millis, 1_710_000_001_234);

        // ...and reading it back must give the original timestamp.
        let stored = field_logs::table
            .select(field_logs::timestamp)
            .first::<Timestamp>(&mut conn)
            .expect("timestamp query should succeed");
        assert_eq!(stored, timestamp);

        let metadata = field_logs::table
            .select((
                field_logs::node_name,
                field_logs::mapped_name,
                field_logs::field_kind,
                field_logs::data_type,
                field_logs::source,
            ))
            .first::<(
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
            )>(&mut conn)
            .expect("metadata query should succeed");
        assert_eq!(
            metadata,
            (
                Some("ECU".into()),
                Some("tank_temperature".into()),
                Some("telemetry".into()),
                Some("uint16".into()),
                Some("telemetry_update".into()),
            )
        );
    }

    /// Grafana queries filter on these texts, so renaming a Rust variant must not change them.
    #[test]
    fn enums_are_stored_as_stable_text() {
        use diesel::{IntoSql, sql_types::Text};

        let (_container, database_url) = start_timescaledb_test_database();
        let mut conn = connect_with_retry(&database_url);
        macro_rules! assert_stored_as {
            ($($value:expr => $text:literal),* $(,)?) => {$(
                let stored = diesel::select($value.into_sql::<Text>())
                    .get_result::<String>(&mut conn)
                    .expect("enum should be writable as text");
                assert_eq!(stored, $text);
            )*};
        }

        assert_stored_as! {
            FieldKind::Telemetry => "telemetry",
            FieldKind::Parameter => "parameter",
            FieldUpdateSource::TelemetryUpdate => "telemetry_update",
            FieldUpdateSource::FieldGetRes => "field_get_response",
            FieldUpdateSource::ParameterSetConfirmation => "parameter_set_confirmation",
            DataType::Float32 => "float32",
            DataType::Int32 => "int32",
            DataType::Int16 => "int16",
            DataType::Int8 => "int8",
            DataType::UInt32 => "uint32",
            DataType::UInt16 => "uint16",
            DataType::UInt8 => "uint8",
            DataType::Boolean => "boolean",
        }
    }

    #[test]
    fn field_log_from_update_contains_field_metadata() {
        use crate::nodes::{ChangedBy, FieldDescriptor, FieldKey, FieldUpdate};
        use liquidcan::payloads::{CanDataType, CanDataValue};

        let timestamp = Timestamp::from_second(100).unwrap();
        let log = FieldLog::from(&FieldUpdate {
            field: FieldDescriptor {
                key: FieldKey {
                    node_id: 5,
                    field_id: 20,
                },
                node_name: "ECU".into(),
                raw_field_name: "valve_raw".into(),
                mapped_name: Some("valve_opening".into()),
                kind: FieldKind::Parameter,
                data_type: CanDataType::UInt8,
            },
            timestamp,
            value: CanDataValue::UInt8(100),
            source: FieldUpdateSource::ParameterSetConfirmation,
            changed_by: Some(ChangedBy::Node),
        });

        assert_eq!(log.timestamp, timestamp);
        assert_eq!((log.node_id, log.field_id), (5, 20));
        assert_eq!(log.field_name, "valve_raw");
        assert_eq!(log.field_value, json!(100));
        assert_eq!(log.node_name, "ECU");
        assert_eq!(log.mapped_name.as_deref(), Some("valve_opening"));
        assert_eq!(log.field_kind, FieldKind::Parameter);
        assert_eq!(log.data_type, DataType::UInt8);
        assert_eq!(log.source, FieldUpdateSource::ParameterSetConfirmation);
    }

    fn start_timescaledb_test_database() -> (testcontainers::Container<GenericImage>, String) {
        let container = GenericImage::new("timescale/timescaledb", "latest-pg16")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_DB", "ferroflow_test")
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .start()
            .expect("timescaledb container should start");

        let host = container
            .get_host()
            .expect("container host should be available")
            .to_string();
        let port = container
            .get_host_port_ipv4(5432)
            .expect("postgres port should be mapped");
        let database_url = format!("postgres://postgres:postgres@{host}:{port}/ferroflow_test");

        let mut conn = connect_with_retry(&database_url);
        conn.run_pending_migrations(MIGRATIONS)
            .expect("migrations should succeed");

        (container, database_url)
    }

    fn connect_with_retry(database_url: &str) -> PgConnection {
        for _ in 0..30 {
            match PgConnection::establish(database_url) {
                Ok(conn) => return conn,
                Err(_) => thread::sleep(Duration::from_millis(500)),
            }
        }

        panic!("failed to connect to test database at {database_url}");
    }
}
