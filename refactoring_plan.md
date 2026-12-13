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
  fields can be read, requested and written without a mapping. Mapping lookups respect the field
  kind.
- Socket: live updates use the event's sample; unmapped fields are named `node:field` everywhere;
  telemetry messages contain only telemetry fields; shutdown, reconnect delay, disconnect detection
  and partial writes are fixed; `PROTOCOL.md` matches the code.
- `chrono` replaced by `jiff`.

## Next steps

Each step is one commit.

### 1. Handle CAN responses correctly

- `FieldGetRes`: check `field_status`. A failed response must not update the cache; it is
  reported on the console and to the webserver as an `error` message.
- `ParameterSetConfirmation` (currently ignored): on `Success`, decode the confirmed value with
  the parameter's registered type, update the cache and emit a field update (logged to the
  database, sent to the webserver as `parameter_set_confirmation`). `NodeToNodeModification`
  (another node changed the parameter) is treated the same way, since its value is the
  parameter's current value. `InvalidParameterID` and `ParameterLocked` don't update the cache and
  are reported like a failed `FieldGetRes`.

### 2. Reject ambiguous names

- Node registration rejects node names and field names containing `:`, and a field whose name is
  already used by another field of the same node (telemetry or parameter). Such a node doesn't
  finish registering; the error goes to the console and the webserver.
- Mapping files reject `:` in node names, raw field names and mapped names.
- Since raw names are now unique per node, looking up a field by raw name no longer depends on its
  kind. A mapping whose `type` doesn't match the kind the node registered is reported as an error
  when it is used.

### 3. One central update path with a typed event

- Route telemetry group updates, field get responses and parameter confirmations through one
  function that decodes the value, stores it and emits the update event.
- Replace the database-shaped `Event::NodeFieldUpdated(FieldLog, …)` with a typed field-update
  event: the field's metadata (key, node name, raw and mapped name, kind, data type), timestamp,
  decoded value and source. The database worker builds its `FieldLog` from that event, so
  `events` no longer depends on `db`.

### 4. Store field metadata in the database

- A new migration adds `node_name`, `mapped_name`, `data_type`, `field_kind` and `source` columns
  to `field_logs`, so the data can be understood in Grafana without knowing the node and field IDs
  of a particular run. Every source is stored: telemetry, field get responses and parameter
  confirmations.

### 5. Batch socket updates

- Keep the latest sample per field in the socket worker and send one `telemetry_delta` per
  interval (50 ms), using a fixed deadline so constant traffic can't postpone a flush.
- Clear pending updates on reconnect and when a full `telemetry` message is sent.

### 6. 4-byte length prefix

- Socket messages and the CLI switch from a 2-byte to a 4-byte big-endian length prefix, which
  removes the 64 KiB limit. This is a breaking change for the webserver. Incoming messages over
  1 MiB are rejected, so a corrupt length can't make FerroFlow allocate huge buffers.

### 7. Cleanups

- Derive an event's `EventKind` from `&Event` instead of cloning every event for every listener.
- Remove the unused `ValueRepresentation` and the `FieldType` alias (use `FieldKind`).
- Record the decisions below in `architecture.md`.

## Deferred

| Item | Why not now |
|---|---|
| Name indexes and `Arc<FieldDescriptor>` | Lookups scan at most a few hundred fields; revisit if profiling shows a need. |
| Revision numbers / watermarks for reconnects | One CAN handler thread, dropping queued events before the snapshot and latest-per-field batching already prevent stale values. |
| Module reorganization | Only worth doing once the APIs above have settled. |
| Bounded channels and backpressure | No observed problem yet; needs a policy per consumer (database lossless, socket coalescing). |
| Validating sequence field references before a sequence starts | Separate task. Today `get_value` turns configuration errors into "no value yet". |
| Hiding the `DashMap` returned by `NodeManager::get_nodes` | Mostly used by tests; low impact. |

## Decisions

- Socket messages use a 4-byte length prefix (step 6).
- The database stores every update source and the field metadata listed in step 4.
- `field_get_response` messages stay broadcasts; there are no request IDs.
- `prev_timestamp` is informational only.
- Node and field names must not contain `:`, and field names must be unique within a node, even
  between telemetry and parameters (step 2).

## Open questions

- **Parameter values for the frontend.** A frontend that shows parameters (valve states,
  setpoints, modes) needs their current values after it connects. Today it only gets them from
  `field_get_response` and `parameter_set_confirmation`, and nodes don't broadcast parameters, so
  FerroFlow often doesn't know them either. Option: request every parameter once a node finishes
  registering, and send parameter values in their own full-snapshot message (or extend
  `telemetry` to all fields with a `type`).
- **Duplicate node names.** Two nodes with different IDs but the same name make `node:field`
  ambiguous. Rejecting the second one would block a board that was replaced and came back on a
  different ID, until FerroFlow restarts, unless offline nodes are removed first.
