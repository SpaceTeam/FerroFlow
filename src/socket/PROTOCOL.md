# Socket Protocol

## Message Format

Messages are sent over TCP. Each message starts with a 4-byte unsigned big-endian length header (the length of the body in bytes), followed by the JSON-encoded message body. FerroFlow closes the connection if it receives a message body longer than 1 MiB.

Every message body is a JSON object:

```json
{
  "type": "message_type",
  "content": {
    // message-specific data
  }
}
```

## Timestamps

All timestamps are milliseconds since the Unix epoch.

- The `timestamp` of a field value is when FerroFlow received that value.
- The `timestamp` of a `telemetry` or `telemetry_delta` message is when FerroFlow generated the message.

## Sequence Numbers

`telemetry` and `telemetry_delta` messages carry a `sequence` number. On each connection, the first `telemetry` message has sequence 0, and every following `telemetry` or `telemetry_delta` message has the previous message's sequence plus one.

A `telemetry` message replaces the client's telemetry state, whatever its sequence number. A `telemetry_delta` applies only on top of the message with the sequence number right before it: if a client receives a delta with any other sequence number, it has missed an update and should send `get_telemetry`. After reconnecting, numbering starts at 0 again.

## Field References

Fields can be referenced by either their mapped name or their raw name.
Mapped names are unique across all nodes, while raw field names are only unique within a node.
Raw names are therefore qualified with the node name: `<node_name>:<field_name>`, for example `ECU:pressure_adc`.
Neither node names nor field names may be empty or contain a `:`.

Commands that target a field use a field reference with two properties:

- `field_name`: a mapped name (`tank_pressure`) or a qualified raw name (`ECU:pressure_adc`). Any field can be referenced by its raw name; only mapped fields have a mapped name.
- `value_type`: `mapped` or `raw`. For `set_parameter`, this says whether the supplied value is a mapped or a raw value. For `request_field`, it has no effect, because the response always contains both.

Mapped value, field selected by mapped name:

```json
{
  "value_type": "mapped",
  "field_name": "tank_pressure"
}
```

Mapped value, field selected by raw name:

```json
{
  "value_type": "mapped",
  "field_name": "ECU:pressure_adc"
}
```

Raw value, field selected by raw name:

```json
{
  "value_type": "raw",
  "field_name": "ECU:pressure_adc"
}
```

Raw value, field selected by mapped name:

```json
{
  "value_type": "raw",
  "field_name": "tank_pressure"
}
```

## Messages From FerroFlow

### Telemetry

Sent at connection and on request. Contains the latest cached value of every telemetry field of every node. Parameter values are sent separately in `parameters`.

```json
{
    "type": "telemetry",
    "content": {
        "sequence": 0,
        "timestamp": 1710000000000,
        "nodes": [
            {
                "id": 5,
                "name": "ECU",
                "telemetry": [
                    {
                        "id": 10,
                        "timestamp": 1710000001000,
                        "name": "tank_pressure",
                        "raw_name": "ECU:pressure_adc",
                        "mapped_name": "tank_pressure",
                        "raw": 198,
                        "value": 100.0,
                        "unit": "bar",
                        "logical": "High"
                    }
                ]
            }
        ]
    }
}
```

If a field has no mapping, `name` equals `raw_name`, `mapped_name` is `null`, `value` equals `raw`, `unit` is empty, and `logical` is `null`.

### Parameters

Sent at connection (after `nodes` and `telemetry`) and on request. Contains the latest cached value of every parameter of every node, in the same format as telemetry values. Parameters FerroFlow hasn't received a value for yet are left out.

FerroFlow requests all parameters of a node as soon as the node finishes registering. Those answers arrive as `field_get_response` messages, and later changes as `parameter_set_confirmation` messages, so a client only needs this message after connecting.

```json
{
    "type": "parameters",
    "content": {
        "timestamp": 1710000000000,
        "nodes": [
            {
                "id": 5,
                "name": "ECU",
                "parameters": [
                    {
                        "id": 20,
                        "timestamp": 1710000000500,
                        "name": "valve_opening",
                        "raw_name": "ECU:valve_raw",
                        "mapped_name": "valve_opening",
                        "raw": 100,
                        "value": 60.0,
                        "unit": "%",
                        "logical": null
                    }
                ]
            }
        ]
    }
}
```

### TelemetryDelta

Sent while telemetry values change, at most once every 50 ms. Contains the latest value of each field that changed since the previous `telemetry` or `telemetry_delta` message sent on the connection; intermediate values within that interval are not sent (the database still stores every value).
See [Sequence Numbers](#sequence-numbers) for detecting missed deltas.

```json
{
  "type": "telemetry_delta",
  "content": {
    "sequence": 1,
    "timestamp": 1710000000020,
    "nodes": [
      {
        "id": 5,
        "name": "ECU",
        "telemetry": [
          {
            "id": 10,
            "timestamp": 1710000000015,
            "name": "tank_pressure",
            "raw_name": "ECU:pressure_adc",
            "mapped_name": "tank_pressure",
            "raw": 199,
            "value": 100.5,
            "unit": "bar",
            "logical": "High"
          }
        ]
      }
    ]
  }
}
```

### Nodes

Sent at connection, whenever the registered node list changes (a node finishes registering, or is removed because it stopped responding to heartbeats), and on request.

```json
{
    "type": "nodes",
    "content": {
        "nodes": [
            {
                "id": 5,
                "name": "ECU",
                "fields": [
                    {
                        "id": 10,
                        "type": "telemetry",
                        "name": "tank_pressure",
                        "raw_name": "ECU:pressure_adc",
                        "mapped_name": "tank_pressure"
                    },
                    {
                        "id": 20,
                        "type": "parameter",
                        "name": "valve_opening",
                        "raw_name": "ECU:valve_raw",
                        "mapped_name": "valve_opening"
                    }
                ]
            }
        ]
    }
}
```

### FieldGetResponse

Sent whenever a node answers a field request, for example after a `request_field` command. Requests made by FerroFlow itself (e.g. by sequences) also produce this message.
The naming rules for unmapped fields are the same as for `telemetry`.

```json
{
    "type": "field_get_response",
    "content": {
        "timestamp": 1710000000500,
        "node_id": 5,
        "node_name": "ECU",
        "raw_name": "ECU:pressure_adc",
        "mapped_name": "tank_pressure",
        "name": "tank_pressure",
        "raw": 198,
        "value": 100.0,
        "unit": "bar",
        "logical": "High"
    }
}
```

### ParameterSetConfirmation

Sent when a node confirms a parameter write, whether requested with `set_parameter` or by FerroFlow itself (e.g. by a sequence). Also sent when a node reports that another node changed one of its parameters. The content is the parameter's new value, in the same format as `field_get_response`, plus `changed_by`:

- `"ferroflow"`: FerroFlow wrote the parameter, because of a `set_parameter` command or a sequence.
- `"node"`: another node, or the node itself, changed the parameter.

```json
{
    "type": "parameter_set_confirmation",
    "content": {
        "timestamp": 1710000000500,
        "node_id": 5,
        "node_name": "ECU",
        "raw_name": "ECU:valve_raw",
        "mapped_name": "valve_opening",
        "name": "valve_opening",
        "raw": 100,
        "value": 60.0,
        "unit": "%",
        "logical": null,
        "changed_by": "ferroflow"
    }
}
```

### Error

Sent when a command could not be processed, for example because it is malformed or references an unknown field. Also sent when a node rejects a parameter write or cannot return a requested field, when a node is removed because it stopped responding, when FerroFlow rejects a node's registration (e.g. because another node already uses its name), and when two boards seem to be using the same node ID.

```json
{
    "type": "error",
    "content": {
        "message": "no mapping exists for tank_presure"
    }
}
```

## Commands To FerroFlow

### SetParameter

Sets a parameter value. With `"value_type": "mapped"`, FerroFlow inverse-applies the mapping before sending the raw CAN value. With `"value_type": "raw"`, FerroFlow converts the JSON value directly to the registered CAN data type.
The node's answer arrives asynchronously as a `parameter_set_confirmation` message, or as an `error` message if the node rejects the write.

```json
{
    "type": "set_parameter",
    "content": {
        "field": {
            "value_type": "mapped",
            "field_name": "valve_opening"
        },
        "value": 60.0
    }
}
```

```json
{
    "type": "set_parameter",
    "content": {
        "field": {
            "value_type": "raw",
            "field_name": "ECU:valve_raw"
        },
        "value": 100
    }
}
```

### RequestField

Asks a node for the current value of a field. The answer arrives asynchronously as a `field_get_response` message, which contains both the raw and the mapped value.

```json
{
    "type": "request_field",
    "content": {
        "field": {
            "value_type": "mapped",
            "field_name": "tank_pressure"
        }
    }
}
```

```json
{
    "type": "request_field",
    "content": {
        "field": {
            "value_type": "raw",
            "field_name": "ECU:pressure_adc"
        }
    }
}
```

### GetNodes

Requests a `nodes` message.

```json
{
    "type": "get_nodes",
    "content": {}
}
```

### GetTelemetry

Requests a full `telemetry` message.

```json
{
    "type": "get_telemetry",
    "content": {}
}
```

### GetParameters

Requests a `parameters` message.

```json
{
    "type": "get_parameters",
    "content": {}
}
```
