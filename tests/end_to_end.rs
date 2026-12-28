//! End-to-end tests: FerroFlow talks to emulated ECUs on a virtual CAN bus, a webserver and a database.

mod common;
mod harness;

use std::{
    thread,
    time::{Duration, Instant},
};

use diesel::{
    OptionalExtension, PgConnection, RunQueryDsl,
    dsl::sql,
    sql_types::{Jsonb, Text},
};
use harness::{Connection, Ecu, FerroFlow, FerroFlowConfig, Vcan, Webserver};
use jiff::Timestamp;
use serde_json::{Value, json};

const MAPPING: &str = r#"
[[mapping.ECU]]
name = "tank_pressure"
type = "telemetry"
raw_field = "pressure_adc"
value = { slope = 0.5, offset = 1.0, unit = "bar" }
logical = [
    { range = { min = 90 }, value = "High" },
    { range = { max = 90 }, value = "Normal" },
]

[[mapping.ECU]]
name = "main_valve"
type = "parameter"
raw_field = "valve_raw"
value = { slope = 0.5, offset = 10.0, unit = "%" }
"#;

const FIELDS: &str = r#"
[TelemetryValues.pressure_adc]
value = 198
datatype = "UInt16"

[Parameters.valve_raw]
value = 100
datatype = "UInt8"
locked = false

[Parameters.igniter]
value = false
datatype = "Boolean"
locked = true
"#;

#[test]
fn ecu_values_reach_the_webserver_and_the_database() {
    let vcan = Vcan::new();
    let webserver = Webserver::start();
    let (_timescaledb, database_url) = common::start_timescaledb();
    // The ECU is already running when FerroFlow starts, so FerroFlow has to ask who is there.
    let _ecu = Ecu::start(&vcan, 5, "ECU", FIELDS);
    let _ferroflow = FerroFlow::start(FerroFlowConfig {
        vcan: &vcan,
        webserver: &webserver,
        mapping: MAPPING,
        database_url: &database_url,
    });
    let mut connection = webserver.accept();

    let node = wait_for_node(&mut connection, "ECU");
    assert_eq!(node["id"], 5);
    let mut fields: Vec<_> = node["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| (&field["name"], &field["raw_name"], &field["type"]))
        .collect();
    fields.sort_by_key(|(name, ..)| name.as_str());
    assert_eq!(
        json!(fields),
        json!([
            ["ECU:igniter", "ECU:igniter", "parameter"],
            ["main_valve", "ECU:valve_raw", "parameter"],
            ["tank_pressure", "ECU:pressure_adc", "telemetry"],
        ])
    );

    // The ECU sends telemetry on its own.
    let delta = connection.wait_for("telemetry_delta", "the pressure", |content| {
        find_value(content, "telemetry", "tank_pressure").is_some()
    });
    let pressure = find_value(&delta, "telemetry", "tank_pressure").unwrap();
    assert_eq!(pressure["raw_name"], "ECU:pressure_adc");
    assert_eq!(pressure["raw"], 198);
    assert_eq!(pressure["value"], 100.0);
    assert_eq!(pressure["unit"], "bar");
    assert_eq!(pressure["logical"], "High");

    // It only sends parameters when asked, which FerroFlow does by itself.
    let valve = wait_for_parameter(&mut connection, "main_valve");
    assert_eq!(valve["raw_name"], "ECU:valve_raw");
    assert_eq!(valve["raw"], 100);
    assert_eq!(valve["value"], 60.0);
    let igniter = wait_for_parameter(&mut connection, "ECU:igniter");
    assert_eq!(igniter["raw"], false);

    let mut db = common::connect_with_retry(&database_url);
    let pressure = wait_for_row(&mut db, "pressure_adc");
    assert_eq!(
        pressure,
        json!({
            "node_id": 5,
            "field_name": "pressure_adc",
            "field_value": 198,
            "node_name": "ECU",
            "mapped_name": "tank_pressure",
            "field_kind": "telemetry",
            "data_type": "uint16",
            "source": "telemetry_update",
        })
    );
    let igniter = wait_for_row(&mut db, "igniter");
    assert_eq!(
        igniter,
        json!({
            "node_id": 5,
            "field_name": "igniter",
            "field_value": false,
            "node_name": "ECU",
            "mapped_name": null,
            "field_kind": "parameter",
            "data_type": "boolean",
            "source": "field_get_response",
        })
    );
}

#[test]
fn webserver_can_change_parameters_unless_they_are_locked() {
    let vcan = Vcan::new();
    let webserver = Webserver::start();
    let _ferroflow = start_ferroflow(&vcan, &webserver);
    let mut connection = webserver.accept();
    let _ecu = Ecu::start(&vcan, 5, "ECU", FIELDS);
    assert_eq!(
        wait_for_parameter(&mut connection, "main_valve")["raw"],
        100
    );
    assert_eq!(
        wait_for_parameter(&mut connection, "ECU:igniter")["raw"],
        false
    );

    // 35 % is raw 50 with the inverse mapping.
    let start = Timestamp::now().as_millisecond();
    connection.send(
        "set_parameter",
        json!({ "field": { "value_type": "mapped", "field_name": "main_valve" }, "value": 35 }),
    );
    let confirmation = connection.wait_for("parameter_set_confirmation", "the valve", |content| {
        content["raw_name"] == "ECU:valve_raw"
    });
    assert_eq!(confirmation["raw"], 50);
    assert_eq!(confirmation["value"], 35.0);
    assert_eq!(confirmation["changed_by"], "ferroflow");
    // Ask the ECU itself, so the test doesn't rely on what FerroFlow remembers.
    request_field(&mut connection, "main_valve");
    let response = wait_for_field_response(&mut connection, "ECU:valve_raw", &json!(50));
    let confirmed_at = confirmation["timestamp"].as_i64().unwrap();
    let answered_at = response["timestamp"].as_i64().unwrap();
    assert!(start <= confirmed_at && confirmed_at <= answered_at);
    assert!(answered_at <= Timestamp::now().as_millisecond());

    connection.send(
        "set_parameter",
        json!({ "field": { "value_type": "raw", "field_name": "ECU:igniter" }, "value": true }),
    );
    let error = connection.wait_for("error", "the locked parameter", |content| {
        content["message"].as_str().unwrap().contains("ECU:igniter")
    });
    assert!(
        error["message"].as_str().unwrap().contains("Locked"),
        "{error}"
    );
    request_field(&mut connection, "ECU:igniter");
    wait_for_field_response(&mut connection, "ECU:igniter", &json!(false));
}

#[test]
fn frozen_ecu_is_removed_and_returns_once_it_responds_again() {
    let vcan = Vcan::new();
    let webserver = Webserver::start();
    let _ferroflow = start_ferroflow(&vcan, &webserver);
    let mut connection = webserver.accept();
    let ecu = Ecu::start(&vcan, 5, "ECU", FIELDS);
    wait_for_node(&mut connection, "ECU");

    ecu.freeze();
    connection.wait_for("nodes", "no nodes", |content| content["nodes"] == json!([]));
    connection.wait_for("error", "the removed node", |content| {
        content["message"].as_str().unwrap().contains("(ECU)")
    });

    // The ECU doesn't know it was removed and doesn't announce itself, it just keeps sending.
    ecu.unfreeze();
    wait_for_node(&mut connection, "ECU");
    connection.wait_for("telemetry_delta", "the pressure", |content| {
        find_value(content, "telemetry", "tank_pressure").is_some()
    });
}

#[test]
fn reflashed_ecu_is_decoded_with_its_new_fields() {
    let vcan = Vcan::new();
    let webserver = Webserver::start();
    let _ferroflow = start_ferroflow(&vcan, &webserver);
    let mut connection = webserver.accept();
    let ecu = Ecu::start(&vcan, 5, "ECU", FIELDS);
    connection.wait_for("telemetry_delta", "the pressure", |content| {
        find_value(content, "telemetry", "tank_pressure").is_some()
    });

    // The new firmware reuses the pressure's field ID and telemetry group for other fields.
    ecu.power_off();
    let _reflashed_ecu = Ecu::start(
        &vcan,
        5,
        "ECU",
        // 0xD8 is -40 as an Int8, 0x3F800000 is 1.0 as a Float32.
        r#"
[TelemetryValues.a_temperature]
value = 0xD8
datatype = "Int8"

[TelemetryValues.pressure_adc]
value = 0x3F800000
datatype = "Float32"

[Parameters]
"#,
    );

    connection.wait_for("nodes", "the new fields", |content| {
        find_node(content, "ECU").is_some_and(|node| {
            let fields = node["fields"].as_array().unwrap();
            fields.len() == 2
                && fields
                    .iter()
                    .any(|field| field["name"] == "ECU:a_temperature")
        })
    });
    let delta = connection.wait_for("telemetry_delta", "the temperature", |content| {
        find_value(content, "telemetry", "ECU:a_temperature").is_some()
    });
    let temperature = find_value(&delta, "telemetry", "ECU:a_temperature").unwrap();
    assert_eq!(temperature["raw"], -40);
    let pressure = find_value(&delta, "telemetry", "tank_pressure").unwrap();
    assert_eq!(pressure["raw"], 1.0);
    assert_eq!(pressure["value"], 1.5);
    assert_eq!(pressure["logical"], "Normal");
}

#[test]
fn restarted_webserver_gets_the_current_state() {
    let vcan = Vcan::new();
    let webserver = Webserver::start();
    let _ferroflow = start_ferroflow(&vcan, &webserver);
    let mut connection = webserver.accept();
    let _ecu = Ecu::start(&vcan, 5, "ECU", FIELDS);
    wait_for_parameter(&mut connection, "main_valve");
    connection.wait_for("telemetry_delta", "the pressure", |content| {
        find_value(content, "telemetry", "tank_pressure").is_some()
    });

    drop(connection);
    let mut connection = webserver.accept();

    // Everything the webserver needs comes first, without it having to ask.
    let (message_type, nodes) = connection.next_message();
    assert_eq!(message_type, "nodes");
    assert!(find_node(&nodes, "ECU").is_some(), "{nodes}");

    let (message_type, telemetry) = connection.next_message();
    assert_eq!(message_type, "telemetry");
    assert_eq!(telemetry["sequence"], 0);
    let pressure = find_value(&telemetry, "telemetry", "tank_pressure").unwrap();
    assert_eq!(pressure["value"], 100.0);

    let (message_type, parameters) = connection.next_message();
    assert_eq!(message_type, "parameters");
    let valve = find_value(&parameters, "parameters", "main_valve").unwrap();
    assert_eq!(valve["value"], 60.0);

    // Updates continue from there, without a gap.
    let delta = connection.wait_for("telemetry_delta", "any value", |_| true);
    assert_eq!(delta["sequence"], 1);
}

fn start_ferroflow(vcan: &Vcan, webserver: &Webserver) -> FerroFlow {
    FerroFlow::start(FerroFlowConfig {
        vcan,
        webserver,
        mapping: MAPPING,
        database_url: "",
    })
}

fn request_field(connection: &mut Connection, field_name: &str) {
    connection.send(
        "request_field",
        json!({ "field": { "value_type": "raw", "field_name": field_name } }),
    );
}

fn wait_for_field_response(connection: &mut Connection, raw_name: &str, raw: &Value) -> Value {
    connection.wait_for(
        "field_get_response",
        &format!("{raw_name} = {raw}"),
        |content| content["raw_name"] == raw_name && content["raw"] == *raw,
    )
}

/// Asks for the parameters until FerroFlow knows the value of the one called `name`.
fn wait_for_parameter(connection: &mut Connection, name: &str) -> Value {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(20) {
        connection.send("get_parameters", json!({}));
        let content = connection.wait_for("parameters", "any content", |_| true);
        if let Some(value) = find_value(&content, "parameters", name) {
            return value.clone();
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("FerroFlow did not learn the value of {name}");
}

fn wait_for_node(connection: &mut Connection, name: &str) -> Value {
    let content = connection.wait_for("nodes", &format!("node {name}"), |content| {
        find_node(content, name).is_some()
    });
    find_node(&content, name).unwrap().clone()
}

fn find_node<'a>(content: &'a Value, name: &str) -> Option<&'a Value> {
    let nodes = content["nodes"].as_array().unwrap();
    nodes.iter().find(|node| node["name"] == name)
}

/// Finds a value by name in a message whose nodes list their values under `kind`.
fn find_value<'a>(content: &'a Value, kind: &str, name: &str) -> Option<&'a Value> {
    let nodes = content["nodes"].as_array().unwrap();
    nodes
        .iter()
        .flat_map(|node| node[kind].as_array().unwrap())
        .find(|value| value["name"] == name)
}

/// Waits for a field's first row in the database and returns it as JSON, without the columns that
/// aren't known in advance (i.e. timestamp and field_id).
fn wait_for_row(db: &mut PgConnection, field_name: &str) -> Value {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        let row = sql::<Jsonb>(
            "SELECT to_jsonb(field_logs) - 'timestamp' - 'field_id' FROM field_logs WHERE field_name = ",
        )
        .bind::<Text, _>(field_name)
        .sql(" ORDER BY timestamp LIMIT 1")
        .get_result(db)
        .optional()
        .expect("the log should be readable");
        if let Some(row) = row {
            return row;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("no row for {field_name} was written");
}
