# Field-Value Refactoring Plan

This document tracks the refactoring of how FerroFlow stores field values and passes them to the
database and the webserver socket.

The lasting rules live in [architecture.md](architecture.md).

## Principles

- **One source of truth.** `CanNode.values` holds the latest value of every registered field, as a
  decoded value in the field's registered CAN type (never `CanDataValue::Raw`).
- **Mapped and logical values are derived** synchronously from that raw value, through the
  immutable `Mapping`.
- **Update events carry the exact sample** that caused them. Consumers never re-read the cache in
  response to an event, because by then it may already hold a newer value.
- **The database and the socket need different batching.** The database stores every sample. The
  socket only needs the latest value per field within a short interval.
- **The socket worker owns its connection state**: batching, reconnects and message encoding. On
  reconnect it drops queued events and starts over with full snapshots.
- **Fields are addressed** by their qualified raw name (`node:field`) or their mapped name. A
  mapping's `type` must match the kind (telemetry or parameter) the node registered.

## Done

- Field identity and lookup: `FieldKey`, `FieldKind`, `FieldSelector`, `FieldDescriptor`. Raw
  fields can be read, requested and written without a mapping.
- Socket: live updates use the event's sample; unmapped fields are named `node:field` everywhere;
  telemetry messages contain only telemetry fields; shutdown, reconnect delay, disconnect detection
  and partial writes are fixed; `PROTOCOL.md` matches the code.
- `chrono` replaced by `jiff`.
- CAN responses: failed field get responses no longer update the cache, and parameter set
  confirmations are handled. Both report problems to the console and the webserver.
- Names: registration rejects `:` in node and field names and duplicate field names within a node;
  mapping files reject `:` too. A mapping whose `type` doesn't match the registered kind fails
  with a clear error.
- One central update path (`NodeManager::apply_field_sample`) and a typed
  `Event::FieldUpdated(Arc<FieldUpdate>)`; the database builds its rows from it, so `events` no
  longer depends on `db`.
- The database stores node name, mapped name, field kind, data type and source with every value.
- Telemetry deltas are batched per connection (50 ms, latest value per field).
- Socket messages use a 4-byte length prefix.
- Cleanups: `EventKind` is derived from `&Event`; `ValueRepresentation` and the `FieldType` alias
  are gone; the decisions are recorded in `architecture.md`.
- Parameter values: FerroFlow requests every parameter once a node finishes registering, and the
  socket sends a `parameters` snapshot at connection and on `get_parameters`.
- `telemetry` and `telemetry_delta` messages carry a per-connection sequence number instead of
  `prev_timestamp`.
- PR 20 (heartbeat backoff, removal of unresponsive nodes) is merged; removal goes through
  `NodeManager` and is reported to the webserver.
- Nodes FerroFlow doesn't know (e.g. removed while still running) are asked to register again
  when they send a message.
- Duplicate node names are rejected.
- A node sending the same heartbeat answer twice is reported as possibly two boards sharing one
  node ID.

## Deferred

| Item | Why not now |
|---|---|
| Name indexes and `Arc<FieldDescriptor>` | Lookups scan at most a few hundred fields; revisit if profiling shows a need. |
| Revision numbers / watermarks for reconnects | One CAN handler thread, dropping queued events before the snapshot and latest-per-field batching already prevent stale values. |
| Module reorganization | Only worth doing once the APIs above have settled. |
| Bounded channels and backpressure | No observed problem yet; needs a policy per consumer (database lossless, socket coalescing). |
| Validating sequence field references before a sequence starts | Separate task. Today `get_value` turns configuration errors into "no value yet". |
| Hiding the `DashMap` returned by `NodeManager::get_nodes` | Mostly used by tests; low impact. |
| Spacing out the parameter requests after a node registers | They are sent all at once, which could overwhelm the bus or the node if it has many parameters. Not a problem so far. |
| Storing more in the database: the whole network state when a node registers, all errors, sequence runs, the mapping at each startup, and the parameter writes FerroFlow requests with their reason (`set_parameter` or a sequence) | Not needed yet. Nodes only confirm that a write succeeded, not which one, so the stored requests would show afterwards who changed a parameter and why. |
| A unique hardware ID in LiquidCAN's node info announcement | Needs a protocol change. It would reliably detect two boards sharing a node ID, which duplicate heartbeat answers only catch most of the time. |

## Decisions

- Socket messages use a 4-byte length prefix.
- The database stores every update source, together with the field's metadata.
- `field_get_response` messages stay broadcasts; there are no request IDs.
- `telemetry` and `telemetry_delta` messages carry a per-connection sequence number (replacing
  `prev_timestamp`), so clients can detect missed deltas.
- Parameter values are sent in their own `parameters` message; `telemetry` stays telemetry-only.
- Node and field names must not contain `:`, and field names must be unique within a node, even
  between telemetry and parameters.
- A node announcing a name that another node ID uses is rejected rather than replacing it, so
  commands never go to the wrong board; it is asked to register again once the name is free.
