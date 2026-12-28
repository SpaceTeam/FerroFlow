
# Basic Invariants:

1. `CanNode.values` is FerroFlows authoritative latest-value cache.
2. Values stored inside the node cache must not be CanDataValue::Raw
3. Mapped values are derived from the raw data produced by the nodes
4. Logical values are derived from the mapped values
5. Database and sockets have different batching policies:
   - Database: Every value is stored in the database (no leaving out of values that were updated multiple times in a batching window)
   - Sockets: Telemetry values are accumulated and sent in one `telemetry_delta` at most every 50 ms, keeping only the latest value per field
6. The Cache is updated before events are emitted. Field-Update events carry the sample that caused them. Consumers mustn't re-read from the cache after receiving an event.
7. Every registered field can be addressed by its raw identity (node_name:field_name) or its mapped name (field_name), if it exists. Both are unique across all nodes.
8. Node and field names must not be empty or contain `:`, node names must be unique across nodes, and field names must be unique within a node, across telemetry and parameters. Registration rejects nodes that break these rules. A mapping's `type` must match the kind the node registered.

# Glossary:
## Field Identity
A fields internal identity is:
```rust
struct FieldKey {
    node_id: u8,
    field_id: u8,
}
```
The raw human-facing identity is:
```text
RawName = "<node_name>:<field_name>"
```
neither the node_name nor the field_name may be empty or contain a `:` character, as it is used as a separator in the raw name.

Optionally, the field can be addressed by it's mapped name, which is unique across all nodes:
```text
MappedName = "<mapped_name>"
``` 
## Raw Value
A decoded CanDataValue in the ECU’s registered data type.

Example:

 ```rust                                                                                                                                                                                                             
   CanDataValue::UInt16(198)                                                                                                                                                                                         
 ```                                                                                                                                                                                                                 

`CanDataValue::Raw(Vec<u8>)` must not be stored in the latest-value cache. It must first be decoded into the registered CAN type.
## Mapped Value
The Mapped value is the value of the field after applying an optional mapping function:
```text
    MappedValue = raw * slope + offset
```
## Logical Value
An optional logical value is a label that can be assigned to a field based on its mapped value.
Logical values are defined in the mapping configuration and can be used to categorize the field's state (e.g., "High", "Normal", "Low").
## Timestamps
- Sample timestamp: when FerroFlow received/decoded that field sample.
- Message timestamp: when a full or delta socket message was generated.

# Telemetry
telemetry and telemetry_delta contain only fields registered as telemetry.

# Node liveness
FerroFlow sends heartbeat requests to every registered node, backing off exponentially while they go unanswered (see `heartbeat` in `config.example.yml`). After `max_unanswered` unanswered requests the node is removed; the webserver gets a `nodes` update and an `error` message. A node that comes back simply registers again. If FerroFlow receives a message from a node it doesn't know (for example one that was removed while it was still running, or whose announcement was missed), it sends that node a `NodeInfoReq` so it registers again, at most once every 5 seconds per node.

An announcement immediately invalidates the node's previous registration, because the node may have been reflashed and its messages must not be decoded with outdated definitions. The node is available again once all its definitions have arrived.

A node that announces a name already used by a node with a different ID is rejected and reported. Since the rejected node keeps sending, it is asked to register again like any unknown node (every 5 seconds), so the error is reported again until the conflict is fixed, and the node registers once the name is free.

Two boards flashed with the same image usually share a node ID as well, and FerroFlow then sees them as one node. If a node sends the same heartbeat answer twice, FerroFlow reports that two boards may be using that node ID (at most every 10 seconds). This doesn't catch every case: identical answers sent at exactly the same time merge into one frame on the bus. Reliable detection would need a unique hardware ID in LiquidCAN's node info announcement.

# Parameters
Nodes don't send parameter values on their own, so FerroFlow requests all parameters of a node as soon as it finishes registering. The socket sends the latest parameter values as a `parameters` message at connection and on request; changes arrive as `field_get_response` and `parameter_set_confirmation` messages.

# Field Update Behaviour

| Input                               | Update latest cache? | Domain value event? | Socket telemetry delta? | Database? | Error Message?         |                                                                                                                      
|-------------------------------------|----------------------|---------------------|-------------------------|-----------|------------------------|                                                                                                                                                                                             
| TelemetryGroupUpdate                | Yes                  | Yes                 | Yes                     | Yes       |                        |                                                                                                                                                                  
| Successful FieldGetRes              | Yes                  | Yes                 | No; send field response | Yes       |                        |                                                                                                                                            
| Failed FieldGetRes                  | No                   | No                  | No; send error          | No        | Yes (Console + Socket) |                                                                                                                                        
| Successful ParameterSetConfirmation | Yes                  | Yes                 | No; send confirmation   | Yes       |                        |                                                                                                                                    
| Failed ParameterSetConfirmation     | No                   | No                  | No; send error          | No        | Yes (Console + Socket) |


# Socket

## Framing
Every message starts with a 4-byte big-endian length prefix. Incoming messages longer than 1 MiB are rejected.

## Request Field
 The request field command does not require distinction between requesting the raw/mapped values, as the response will always contain both
Field get responses are broadcast to every connection, including responses to requests FerroFlow made itself (e.g. from sequences). There are no request IDs.
## Sequence numbers
Each connection numbers its `telemetry` and `telemetry_delta` messages consecutively, starting at 0 with the first `telemetry` message. A client that sees a gap in the numbers has missed a delta and should request a full `telemetry` message.
## Reconnection
After reconnection any Delta buffers are cleared and the data is transmitted from an empty state. 

# Field Selection/Representation
Fields can be selected by their qualified raw name(`<node_name>:<field_name>`) or by their mapped name (`<mapped_name>`).

# Database
Every field update is stored: telemetry, field get responses and parameter confirmations. Besides the timestamp, node and field IDs, raw field name and value, each row records the node name, mapped name, field kind (`telemetry`/`parameter`), CAN data type and update source, so data stays understandable when node or field IDs change between runs.

# Mapping
All Failures during mapping must be logged to the user over the console and socket

