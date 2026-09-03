# Telemetry and Field-Value Refactoring Plan

## Purpose

This document records the current FerroFlow field-value architecture, the inconsistencies found during review, and a staged plan for refactoring it.

The primary goals are:

- Keep raw values available for synchronous cached reads and asynchronous CAN refresh requests.
- Support mapped and logical values without creating a second inconsistent source of truth.
- Deliver exact live updates to the socket and database.
- Batch database and socket traffic according to their different requirements.
- Clarify where field identity, metadata, current values, mappings, DTOs, and historical values live.
- Reduce coupling between `nodes`, `events`, `socket`, and `db`.

No implementation changes are prescribed as a single mandatory rewrite. The plan is deliberately staged so that behavior and type boundaries can be stabilized before files and modules are reorganized.

---

## 1. Current architecture and value ownership

### Runtime data inventory

| Data | Current location | Current representation |
|---|---|---|
| Registered node metadata | `NodeManager.can_nodes` → `CanNode` | `RegistrationInfo` |
| Registering/incomplete nodes | `NodeManager.registering_nodes` | `Mutex<HashMap<u8, CanNode>>` |
| Registered telemetry metadata | `CanNode.telemetry_fields` | `HashMap<u8, FieldInfo>` |
| Registered parameter metadata | `CanNode.parameter_fields` | `HashMap<u8, FieldInfo>` |
| Telemetry group definitions | `CanNode.telemetry_groups` | `HashMap<u8, TelemetryGroupDefinition>` |
| Latest field values | `CanNode.values` | `DashMap<u8, (DateTime<Utc>, CanDataValue)>` |
| Mapping definitions | `NodeManager.mapping` | `Mapping` / `MappingEntry` |
| Latest mapped values | Not stored | Calculated on access |
| Latest logical values | Not stored | Calculated on access |
| Historical values | PostgreSQL `field_logs` | `FieldLog`, with raw value represented as JSON |
| Current full socket view | Not stored separately | Constructed through snapshot methods |
| Pending socket telemetry batch | In-progress only | `Vec<FieldValueSnapshot>` in `TelemetryBatchBuffer` |

The existing useful invariant is:

> `CanNode.values` is the authoritative store for the latest value of a registered field, and the stored value is intended to be the decoded, typed raw CAN value.

That invariant should be preserved. Mapped and logical values should remain derived unless profiling demonstrates that mapping is expensive enough to justify a cache.

### Current incoming telemetry path

```text
CAN frame
  → CAN receive worker
  → Event::CanMessageReceived
  → CAN-message handler
  → NodeManager
  → CanNode.values
  → Event::NodeFieldUpdated(FieldLog, source)
      ├── database worker
      └── socket worker
```

The socket worker does not receive the complete updated value. It receives a `FieldLog`, extracts the node and field IDs, and then asks `NodeManager` for the latest `FieldValueSnapshot`.

### Current query and command paths

Cached reads are performed through methods such as:

- `try_get_raw_value`
- `try_get_mapped_value`
- `try_get_logical_value`
- `try_get_value`
- `field_value_snapshot_by_id`
- `field_value_snapshot_by_mapped_name`
- `telemetry_snapshot`

CAN commands are performed through:

- `request_value`
- `set_raw_value`
- `set_mapped_value`
- `set_value`

The sequence runner accesses values directly through `NodeManager::get_value` and writes through `NodeManager::set_value`.

---

## 2. Current data-type review

### 2.1 `CanDataValue`

`CanDataValue` is the correct representation for authoritative raw runtime values because it preserves the LiquidCAN type:

- `Float32`
- Signed and unsigned integer variants
- `Boolean`
- `Raw(Vec<u8>)`

The `Raw(Vec<u8>)` variant has a special meaning in LiquidCAN: it represents bytes that could not yet be decoded because the expected field type was not available during message deserialization. It should not generally survive into the node-value cache.

Desired invariant:

```text
LiquidCAN wire boundary:
    CanDataValue::Raw may occur

Registered node state:
    values have been decoded using FieldInfo.data_type
    CanDataValue::Raw should not occur
```

`FieldGetRes` currently performs this conversion with `convert_from_raw`. Telemetry-group unpacking already yields typed values.

### 2.2 `MappedValue`

The mapping layer currently returns:

```rust
pub struct MappedValue {
    pub value: f64,
    pub unit: String,
}
```

This is a reasonable domain result for a numeric mapping.

However, `NodeManager::get_value` also returns `MappedValue` for a raw-name request. In that case it converts the raw value to `f64` and attaches an empty unit. As a result, the same return type means two different things:

```text
get_value("tank_pressure")
    → mapped numeric value

get_value("ECU:pressure_adc")
    → raw numeric value wrapped as MappedValue
```

Possible resolutions:

1. Rename this common result to `NumericValue` and include which representation it contains.
2. Require callers to explicitly choose `latest_raw` or `latest_mapped`.
3. Require sequence definitions to use mapped names and remove mixed semantics from sequence reads.

### 2.3 `LogicalValue`

`LogicalValue` currently wraps `toml::Value`. This leaks the mapping configuration format into runtime domain logic.

Snapshots later convert the TOML value into `serde_json::Value`. Conversion failures are silently represented as JSON `null`.

Preferred direction:

- Convert and validate logical values while loading mappings.
- Use a runtime/domain value type independent of TOML.
- If logical values are intended for the socket, ensure they are JSON-compatible at mapping-load time.

### 2.4 `FieldValueSnapshot`

The current type is:

```rust
pub struct FieldValueSnapshot {
    pub id: u8,
    pub timestamp: DateTime<Utc>,
    pub node_name: String,
    pub raw_name: String,
    pub mapped_name: Option<String>,
    pub name: String,
    pub raw: serde_json::Value,
    pub value: serde_json::Value,
    pub unit: String,
    pub logical: serde_json::Value,
}
```

It currently acts as several things at once:

- A domain projection
- A cached-state query result
- An almost-complete socket DTO
- A proposed live event payload
- A proposed batch-buffer element

Problems with that combination:

1. `id` is only a field ID; there is no node ID, so the value is not independently identifiable.
2. It introduces `serde_json::Value` into the node/domain layer.
3. `value` means “mapped value if mapping succeeded, otherwise raw value.”
4. `name` similarly means “mapped name if present, otherwise a raw-derived name.”
5. A mapping failure silently falls back to the raw value.
6. It does not include field kind or registered CAN data type.
7. It clones node and field names for every update.
8. Its name suggests a current-state query, but it is also being considered as an exact update event.

A domain update type should remain strongly typed and complete. JSON-oriented fallback fields should be produced by socket DTO conversion instead.

### 2.5 `NodeTelemetrySnapshot`

`NodeTelemetrySnapshot` groups field snapshots by node in the same general shape as the socket protocol:

```rust
pub struct NodeTelemetrySnapshot {
    pub id: u8,
    pub name: String,
    pub telemetry: Vec<FieldValueSnapshot>,
}
```

This is suitable as a read-model shape, but not as the fundamental live update type.

`NodeManager::telemetry_snapshot()` currently iterates over all entries in `CanNode.values`. A parameter value can enter that map through `FieldGetRes`, so a structure called `NodeTelemetrySnapshot` can contain parameters.

A product/API decision is needed:

- Does “telemetry” contain only registered telemetry fields?
- Or does it mean all currently known field values, including parameters?

The implementation should filter or rename the type according to that decision.

### 2.6 Socket DTOs

The socket module defines private transport DTOs such as:

- `TelemetryContent`
- `TelemetryDeltaContent`
- `TelemetryNodeContent`
- `TelemetryFieldContent`
- `NodesContent`
- `NodeContent`
- `FieldContent`
- `FieldGetResponseContent`

Keeping JSON-oriented DTOs private to the socket module is a good boundary.

Current inconsistencies:

1. `TelemetryFieldContent` does not contain `timestamp`.
2. The protocol and socket tests expect every telemetry field to contain a timestamp.
3. `FieldValueSnapshot.timestamp` is dropped during conversion to `TelemetryFieldContent`.
4. `DateTime<Utc>` would normally serialize differently from the millisecond integer required by the protocol, so the conversion must explicitly use `timestamp_millis()`.
5. `FieldGetResponseContent` does not include the field ID or sample timestamp, unlike telemetry values.
6. Full telemetry and telemetry deltas use node-grouped values, while field-get responses use a separate flat shape.

### 2.7 `FieldLog`

`FieldLog` is a database insert model:

```rust
pub struct FieldLog {
    pub timestamp: DateTime<Utc>,
    pub node_id: i16,
    pub field_id: i16,
    pub field_name: String,
    pub field_value: serde_json::Value,
}
```

It should not be a general domain event payload. Currently:

```rust
Event::NodeFieldUpdated(crate::db::FieldLog, NodeFieldUpdateSource)
```

causes the general event layer to depend on the database layer. The socket then has to reconstruct the richer value it needs by querying `NodeManager`.

Desired dependency direction:

```text
Domain FieldUpdated event
    ├── db converts it to FieldLog
    └── socket converts it to socket DTOs
```

---

## 3. Field identity and value representation

The current architecture conflates two independent questions.

### Question A: how is the field identified?

A field can be selected by:

- Numeric node and field IDs
- Qualified raw name
- Mapped name

### Question B: which value representation is requested or supplied?

The value can be:

- Raw
- Mapped

The socket protocol intends these to be orthogonal. It documents operations such as:

- Raw value resolved by raw name
- Raw value resolved by mapped name
- Mapped value resolved by raw name
- Mapped value resolved by mapped name

The current type is:

```rust
enum FieldReference {
    Mapped { field_name: String },
    Raw { field_name: String },
}
```

The variant is used as the value representation, while the syntax of `field_name` is independently used to determine how the field is resolved. The variant names therefore appear to describe selection even though they actually describe representation.

A clearer internal model would be:

```rust
enum FieldSelector {
    Id {
        node_id: u8,
        field_id: u8,
    },
    RawName {
        node_name: String,
        field_name: String,
    },
    MappedName(String),
}

enum ValueRepresentation {
    Raw,
    Mapped,
}

struct FieldReference {
    selector: FieldSelector,
    representation: ValueRepresentation,
}
```

The wire protocol does not have to be changed immediately. Existing requests can be parsed into this clearer internal representation.

### Raw-name resolution currently requires a mapping

`NodeManager::resolve_mapping_by_name` always begins with a mapping lookup. Therefore these operations cannot access an unmapped registered field:

- `request_value`
- `try_get_raw_value`
- `set_raw_value`

This conflicts with the snapshot and socket protocol behavior, which explicitly support fields with no mapping.

Raw-name resolution should use runtime node registration directly:

```text
(node name, raw field name)
    → registered FieldKey / FieldDescriptor
```

Mapping should only be required when:

- Resolving a mapped alias
- Converting raw to mapped
- Converting mapped to raw
- Calculating a logical value

If a caller selects a field by mapped name but requests its raw value, mapping is used only for alias resolution, not for value conversion.

### Colon-based name inference

The current code infers raw versus mapped names with:

```rust
fn is_mapped_name(field_name: &str) -> bool {
    !field_name.contains(':')
}
```

This convention is repeated implicitly across the API and assumes that node and field names cannot contain colons. That invariant is not clearly validated for LiquidCAN names.

The convention can remain at configuration/protocol boundaries, but should be parsed once into a `FieldSelector` rather than repeatedly driving domain behavior from string syntax.

---

## 4. Mapping architecture and consistency

### Mapping does not need its own worker

The mapping operation consists primarily of:

- Name/index lookup
- Linear arithmetic
- Logical range lookup

A new asynchronous pipeline such as:

```text
RawFieldUpdated
  → mapping worker
  → MappedFieldUpdated
  → database/socket
```

would add:

- Another channel and queue
- More event cloning
- More scheduling and context switching
- Eventual consistency between raw and mapped views
- Additional shutdown ordering
- More opportunities for dropped or reordered events

The mapping calculation itself is unlikely to dominate the cost compared with JSON conversion, event cloning, database I/O, and network I/O.

Preferred approach:

> Keep mapping as an immutable synchronous component, owned or borrowed by the `NodeManager` facade, and project each exact incoming sample before publishing the domain update.

This does not require all mapping implementation to remain physically inside `node_manager.rs`. The mapping catalog can remain a separate pure module.

### Mapping field kind versus registered field kind

There are currently two sources for field kind:

- LiquidCAN registration:
  - `CanNode.telemetry_fields`
  - `CanNode.parameter_fields`
- Mapping configuration:
  - `MappingEntry.field_type`

They can disagree.

Current behavior is inconsistent in that situation:

- Snapshot construction looks up a mapping by node/raw name without verifying mapping `FieldType`.
- Command resolution selects `telemetry_fields` or `parameter_fields` based on mapping `FieldType`.
- A mismatched mapping can therefore appear in a snapshot but fail when used by commands.

Mappings should be bound to registered fields after node registration. The binding should validate:

- The mapping’s node exists.
- The raw field exists on that node.
- Mapping field kind agrees with registered field kind.
- Mapped aliases are globally unique.

### Repeated lookup and scanning

Current mapping and target resolution repeatedly scans mapping and node structures:

- `Mapping::get_mapping_for_name` scans nodes/entries.
- `NodeManager::resolve_mapping_target` scans registered nodes and fields.
- Snapshot generation performs mapping lookups repeatedly.

A runtime registry should maintain indexes such as:

```text
FieldKey → FieldDescriptor
QualifiedRawName → FieldKey
MappedName → FieldKey
```

This makes field resolution direct and also provides a single place to validate mapping/registration consistency.

---

## 5. Proposed domain model

The following types describe conceptual responsibilities. Exact names can be adjusted during implementation.

### 5.1 Stable runtime field identity

```rust
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct FieldKey {
    pub node_id: u8,
    pub field_id: u8,
}
```

This should be used as the in-memory key for updates and batching.

### 5.2 Immutable registered field metadata

```rust
pub struct FieldDescriptor {
    pub key: FieldKey,
    pub node_name: String,
    pub raw_field_name: String,
    pub mapped_name: Option<String>,
    pub kind: FieldKind,
    pub data_type: CanDataType,
}
```

A descriptor is the result of joining LiquidCAN registration metadata with the optional mapping definition.

Possible optimization:

- Store descriptors behind `Arc<FieldDescriptor>`.
- Reuse them in samples/events instead of cloning all names per update.

### 5.3 Authoritative raw sample

```rust
pub struct RawFieldSample {
    pub key: FieldKey,
    pub timestamp: DateTime<Utc>,
    pub value: CanDataValue,
}
```

This is the value that belongs in the latest-value store.

Optional future addition:

```rust
pub revision: u64
```

A monotonic revision can provide reliable update ordering and reconnect watermarks.

### 5.4 Derived/projected sample

```rust
pub struct ProjectedFieldValue {
    pub descriptor: Arc<FieldDescriptor>,
    pub sample: RawFieldSample,
    pub mapped: Option<MappedValue>,
    pub logical: Option<LogicalValue>,
}
```

Advantages over using `FieldValueSnapshot` everywhere:

- Raw data remains strongly typed.
- Mapping absence is explicit.
- There is no overloaded generic `value` field.
- JSON conversion happens at the socket/database boundary.
- The value contains complete node/field identity.
- Immutable names and metadata can be shared.

Possible terminology:

- `RawFieldSample`: exact authoritative sample
- `ProjectedFieldValue`: mapped view of an exact sample
- `FieldValueSnapshot`: current-state query DTO, if still useful
- `TelemetryFieldContent`: socket DTO
- `FieldLog`: database DTO

### Mapping failure representation

The current code silently falls back to raw data when mapping fails. This can produce a contradictory result where `mapped_name` is present but `value` is raw and `unit` is empty.

A decision is needed about projection failures:

- Reject invalid mappings at startup/registration as much as possible.
- Preserve and publish the raw sample even if projection fails.
- Represent mapped projection failure distinctly from “no mapping exists.”
- Log or expose a quality/error state rather than silently pretending raw is mapped.

The wire DTO may retain the current convenience behavior for compatibility, but the domain type should remain explicit.

---

## 6. Proposed incoming field-update flow

All value-producing CAN messages should converge on one internal update path.

```text
CAN message
  → NodeManager resolves registered FieldDescriptor
  → raw bytes are decoded using descriptor.data_type
  → authoritative RawFieldSample is stored
  → that exact sample is synchronously projected through Mapping
  → FieldValueUpdated event is emitted
      ├── DB worker converts it to FieldLog
      └── socket worker converts/batches it for transport
```

Conceptual central method:

```rust
fn apply_field_sample(
    &self,
    key: FieldKey,
    timestamp: DateTime<Utc>,
    raw_value: CanDataValue,
    source: FieldUpdateSource,
) -> Result<Arc<ProjectedFieldValue>>
```

It should:

1. Resolve and validate node/field metadata.
2. Ensure the value is decoded to the registered `CanDataType`.
3. Update the authoritative latest-value cache.
4. Build a projection from the exact incoming value.
5. Release node/cache guards before dispatching where practical.
6. Emit a complete domain event.

The following inputs should use this path:

- `TelemetryGroupUpdate`
- Successful `FieldGetRes`
- Successful `ParameterSetConfirmation`

This removes duplicated storage, conversion, logging, and dispatch behavior from individual handlers.

---

## 7. Domain event boundary

### Current problem

The current event is database-shaped:

```rust
Event::NodeFieldUpdated(FieldLog, NodeFieldUpdateSource)
```

The socket then re-queries `NodeManager` using the IDs in `FieldLog`.

This creates a race:

```text
1. Value A is stored and event A is queued.
2. Value B is stored before socket handles event A.
3. Socket handles event A and asks NodeManager for the latest value.
4. Socket sends B while processing event A.
```

The event is therefore only a notification, not a representation of the update that occurred.

### Proposed event

Conceptually:

```rust
Event::FieldValueUpdated {
    value: Arc<ProjectedFieldValue>,
    source: FieldUpdateSource,
}
```

The exact shape may differ, but it should be:

- Independent of `db` and `socket`
- Complete enough that consumers do not need to re-query latest state
- Strongly typed until converted by a boundary adapter
- Cheap to fan out, preferably by using `Arc` for the larger payload

### Full snapshot versus exact update

These are separate use cases:

#### Full/current-state query

```text
socket get_telemetry
  → read all latest RawFieldSamples
  → project each through the same projector
  → convert to full socket DTO
```

#### Live update

```text
new CAN sample
  → store sample
  → project that exact sample
  → publish exact update event
```

Both paths should call the same pure projection logic so that live and full representations do not drift.

---

## 8. Query and command API cleanup

Cached reads and asynchronous CAN requests should be separate operations.

### Proposed query surface

```rust
fn resolve_field(
    &self,
    selector: &FieldSelector,
) -> Result<Arc<FieldDescriptor>>;

fn latest_raw(
    &self,
    selector: &FieldSelector,
) -> Result<Option<RawFieldSample>>;

fn latest_projected(
    &self,
    selector: &FieldSelector,
) -> Result<Option<ProjectedFieldValue>>;
```

### Proposed asynchronous refresh operation

```rust
fn request_refresh(
    &self,
    selector: &FieldSelector,
) -> Result<()>;
```

Terminology should consistently indicate behavior:

- `latest_*` or `read_cached_*`: synchronous local cache access
- `request_*`: sends a CAN request and completes asynchronously
- `set_*`: sends a CAN write command

### Proposed write behavior

A write should separately specify:

- Which field is selected
- Whether the supplied value is raw or mapped

```rust
fn set_parameter(
    &self,
    reference: &FieldReference,
    value: InputValue,
) -> Result<()>;
```

Mapping is used only when the input representation is mapped.

### Error handling

The convenience methods such as `get_value` currently convert all errors into `None`. The sequence runner therefore cannot distinguish:

- No sample has arrived yet
- Field does not exist
- Mapping is invalid
- Registered field does not match mapping
- Raw value cannot be converted to a number

For control logic, invalid configuration should not look like temporarily missing telemetry. Sequence evaluation should use a fallible API or validate all referenced fields before running.

---

## 9. Telemetry batching architecture

### Database and socket batches have different semantics

A shared batch in front of both consumers is not appropriate.

#### Database batching

The database normally needs every sample:

```text
FieldValueUpdated
  → convert to FieldLog
  → Vec<FieldLog>
  → bulk insert
```

#### Socket batching

The socket usually needs only the latest value for each field during a batching interval:

```text
FieldValueUpdated
  → HashMap<FieldKey, ProjectedFieldValue>
  → telemetry_delta
```

If one field changes ten times in an interval:

- The DB may need all ten values.
- The socket likely needs only the tenth value.

This policy must be confirmed before implementation, but it demonstrates why the consumers need separate batchers.

### `TelemetryBatchBuffer` location and responsibilities

The current in-progress type is located under `node_manager`, owns a receiver, owns a sink, and starts a thread. This crosses several boundaries.

After reviewing the socket worker, the cleaner design is likely a non-threaded socket-owned state object:

```rust
struct TelemetryDeltaBuffer {
    pending: HashMap<FieldKey, Arc<ProjectedFieldValue>>,
    next_flush_at: Option<Instant>,
}
```

Possible operations:

```rust
fn push(&mut self, update: Arc<ProjectedFieldValue>);
fn is_due(&self, now: Instant) -> bool;
fn take_batch(&mut self) -> Vec<Arc<ProjectedFieldValue>>;
fn clear(&mut self);
```

It should not:

- Own a thread
- Subscribe to the global event dispatcher
- Own a serialized-byte sink
- Know about the database
- Own or borrow a thread scope

The existing socket worker already owns:

- The event receiver
- The TCP stream
- Reconnection handling
- Socket serialization
- Full-snapshot sending
- Delta timestamps/watermarks

Keeping the buffer inside that worker avoids ambiguous ownership of the TCP connection and reconnect state.

A clearer name would be `TelemetryDeltaBuffer` or `SocketTelemetryBatch`, rather than a generic `TelemetryBatchBuffer`.

### Sink abstraction concern

The current proposed trait accepts serialized bytes:

```rust
fn send_telemetry(&self, telemetry: Vec<u8>);
```

Problems:

- It couples batching to serialization.
- A real `TcpStream` write generally requires mutable access.
- It is not suitable for the DB, which consumes typed rows rather than socket bytes.
- Reconnection cannot be cleanly handled by an isolated generic sink.

If a sink abstraction remains useful, it should accept typed batches and probably use `&mut self`. However, no sink trait is needed if batching is simply state inside the socket worker.

### Flush deadlines

Calling `recv_timeout(flush_interval)` repeatedly resets the timeout after every message. Under continuous traffic, a batch can be delayed indefinitely unless a batch-size limit is reached.

Use a fixed deadline:

```text
first pending item arrives
  → next_flush_at = now + interval

subsequent receives
  → wait only until next_flush_at
```

The worker should flush on:

- Deadline
- Optional size limit
- Graceful shutdown, where useful
- Before replacing a connection only if delivery semantics require it

---

## 10. Socket reconnect and update ordering

Reconnection introduces a consistency issue once live events carry exact samples.

While disconnected:

- Events may accumulate in the socket receiver.
- Some events are currently discarded in reconnect waits.
- On reconnect, the worker sends a current full snapshot.

If old exact update events remain queued after the snapshot, the client can regress:

```text
1. Old update A queues while disconnected.
2. New update B reaches the authoritative cache.
3. Reconnect sends full snapshot containing B.
4. Queued event A is sent as a delta.
5. Client regresses from B to A.
```

A reconnect policy must therefore be explicit:

1. Clear pending socket deltas.
2. Drain or ignore stale telemetry events.
3. Capture/send a fresh full snapshot.
4. Establish a snapshot watermark.
5. Process only updates newer than that watermark.

A monotonic revision is safer than a timestamp for this purpose:

```rust
pub struct RawFieldSample {
    // ...
    pub revision: u64,
}
```

The current `timestamp`/`prev_timestamp` pair is based on wall-clock milliseconds. It is not a reliable causal sequence because:

- Multiple messages can have the same millisecond timestamp.
- Wall clocks are not guaranteed to be monotonic.
- The socket timestamp is send time, while field timestamps are sample/ingestion time.

If `prev_timestamp` is intended only for display, this may be acceptable. If it is intended for gap detection, replace or supplement it with a sequence/revision.

---

## 11. Database semantics

The current database stores:

- Timestamp
- Numeric node ID
- Numeric field ID
- One `field_name`
- JSON value

Questions and issues:

1. Node and field numeric IDs may not remain stable across restarts or firmware changes.
2. The current manager generally logs the unqualified raw field name.
3. The DB does not store the node name.
4. The DB does not store the mapped alias.
5. The DB does not store the registered CAN data type.
6. The DB does not store update source.
7. Both periodic telemetry and requested field-get values are logged, potentially creating duplicate observations.
8. Mapping configuration can change, making historical mapped interpretation ambiguous.

A recommended database contract is:

> Persist exact raw samples with enough stable metadata to interpret them later.

Fields to consider preserving:

- `timestamp`
- `node_id`
- `field_id`
- `node_name`
- Qualified raw field name
- Optional mapped name
- Raw value
- CAN data type
- Field kind
- Update source

Whether to persist mapped values as well is a product decision:

- Persisting raw values allows later reprocessing.
- Reproducing the historical mapped value requires versioned mapping definitions.
- Persisting mapped values records what the application believed at ingestion time but duplicates derived data.

`FieldLog` should be created in `db`, for example through a conversion from the domain update. It should not define the event schema.

The DB must also explicitly decide which sources to persist:

- Telemetry updates only
- Field-get responses as well
- Parameter-set confirmations as well

---

## 12. CAN response inconsistencies

### `FieldGetRes`

`FieldGetResPayload` includes `field_status`, but `NodeManager::handle_field_get_res` currently ignores it and proceeds to decode/store the value.

Desired behavior:

- Check status first.
- Only successful responses update the latest-value store.
- Failed responses should produce a command/result error path, not a value update.

### `ParameterSetConfirmation`

LiquidCAN defines `ParameterSetConfirmation`, but `NodeManager::handle_can_message_from_node` does not currently handle it.

At the same time, `NodeFieldUpdateSource::ParameterSetConfirmation` exists and the socket has a placeholder match arm for it.

Desired behavior:

- Handle the confirmation message.
- Check its status.
- Decode the confirmed value according to registered parameter type.
- Update the authoritative cache only on the appropriate statuses.
- Emit a field update for successful confirmed values.
- Emit a command/result error for rejected writes.

### Request correlation

`request_field` is asynchronous, but the protocol has no request ID. Any `FieldGetRes` is sent as a `field_get_response`, regardless of which subsystem initiated it.

A decision is needed:

- Treat field-get responses as broadcasts, or
- Add request IDs and track pending requests so responses can be correlated.

The current `value_type` on a request is also not retained until the response. This currently has no visible effect because `FieldGetResponseContent` contains both raw and mapped values. If responses always contain both representations, `request_field` may not need a value-representation choice at all; it only needs a field selector.

---

## 13. Snapshot and naming inconsistencies

### Unmapped `name`

The protocol says that for an unmapped field:

```text
name == raw_name
```

`nodes_snapshot()` uses the qualified raw name in that case. The older field-value snapshot path used the local unqualified field name. These paths should agree.

A cleaner domain model avoids generic `name` entirely and exposes:

- `raw_field_name`
- Qualified raw name
- Optional `mapped_name`

The socket DTO can then calculate its convenience `name` consistently.

### Full snapshot atomicity

`telemetry_snapshot()` iterates concurrent maps. It can observe fields at slightly different moments and is not a transactional point-in-time snapshot.

This may be acceptable, but the outer timestamp should then mean “response generated at” rather than “all fields were sampled at.” Each field’s own sample timestamp should be included in the DTO.

### Field descriptor export

`NodeSnapshot` publicly contains `Vec<FieldSnapshot>`, but `FieldSnapshot` is not re-exported alongside the other snapshot types. That creates an awkward public API where callers can use inferred values but cannot easily name the public field type through the expected module path.

The refactor should expose a deliberate descriptor/read-model type instead of leaking a type from a private snapshots module.

---

## 14. Socket protocol documentation inconsistencies

The protocol documentation currently contains mismatches that should be resolved after the internal model is decided:

1. Field references use `field_name` in one section and `name` in command examples.
2. Some raw-name examples use `ECU:tank_pressure`, while the declared raw field elsewhere is `ECU:pressure_adc`.
3. The documentation says `value_type` controls the requested result, but field-get responses contain both raw and mapped values.
4. Telemetry examples include per-field timestamps, while `TelemetryFieldContent` currently omits them.
5. The exact meaning of full telemetry versus all current field values is unclear.
6. The semantics of `timestamp` and `prev_timestamp` need to state whether they are wall-clock metadata or continuity tokens.

---

## 15. Sequence API inconsistencies

The sequence runner uses:

```rust
node_manager.get_value(&field)
node_manager.set_value(&param, value)
```

The representation is inferred from whether the string contains a colon:

- Mapped name → mapped numeric value
- Qualified raw name → raw numeric value

This is concise, but implicit.

Additional issues:

- `get_value` suppresses all errors and returns `None`.
- Sequence conditions cannot distinguish missing telemetry from invalid configuration.
- The sequence JSON schema describes numeric values as “logical values,” while implementation compares or writes numeric mapped/raw values; it does not consume `LogicalValue` labels.

Recommended direction:

- Validate all sequence field references before a sequence starts.
- Make raw/mapped representation explicit internally.
- Use fallible reads during execution, with a deliberate policy for temporarily missing samples.
- Correct schema wording from “logical value” if values are actually mapped numeric values.

---

## 16. Public state and encapsulation

`NodeManager::get_nodes()` returns:

```rust
&DashMap<u8, CanNode>
```

This leaks:

- The chosen concurrent collection
- Mutable node internals
- Registration maps
- The raw value-cache layout

It is currently used mostly by tests and integration checks, but it prevents `NodeManager` from enforcing strong invariants or changing storage later.

Preferred long-term API:

- `node_count()`
- `node_snapshot(...)`
- `nodes_snapshot()`
- Targeted test/query methods

Tests inside the node module can retain private access where necessary. External tests should consume public behavior or explicit read models.

---

## 17. Event-dispatcher overhead and delivery policy

The concern about update-pipeline overhead is valid, but the current event dispatcher is likely more significant than mapping arithmetic.

For each listener, dispatch currently effectively does:

```rust
EventKind::from(event.clone())
sender.send(event.clone())
```

This means a potentially string-heavy event is cloned to inspect its kind and cloned again for delivery.

Potential improvements:

1. Determine event kind from `&Event`, not by consuming a cloned event.
2. Put large immutable update payloads behind `Arc`.
3. Avoid serializing to JSON before fan-out.
4. Consider bounded queues or explicit backpressure.
5. Remove disconnected listeners instead of logging a failed send forever.

The current `mpsc::channel` queues are unbounded. A slow DB or socket consumer can cause unbounded memory growth under sustained telemetry.

Different consumers also need different delivery policies:

- DB: usually no loss; apply backpressure or durable buffering.
- Socket: latest-per-field coalescing is acceptable and desirable.
- Control events: should not be dropped behind large telemetry backlogs.

A single general-purpose unbounded event stream does not express those policies. This does not necessarily require replacing the dispatcher immediately, but the distinction should guide later work.

Adding a separate event-driven mapping stage would double down on the existing cloning and queue behavior, so it should not be the first solution.

---

## 18. Suggested module responsibilities

A possible target layout is:

```text
nodes/
  node_manager.rs
      CAN/node orchestration and public application facade

  node_registry.rs
      registered nodes, field descriptors, and name indexes

  value_store.rs
      latest RawFieldSample per FieldKey

  mapping.rs
      immutable mapping catalog and pure conversions

  field_value.rs
      FieldKey, FieldDescriptor, RawFieldSample,
      ProjectedFieldValue, FieldUpdateSource

  snapshots.rs
      complete current-state queries/read models

socket/
  mod.rs
      socket event loop, commands, connection lifecycle

  telemetry_delta_buffer.rs
      non-threaded socket-specific coalescing

  dto.rs
      protocol request/response types and conversions

db/
  mod.rs
      database worker and lossless batching

  models.rs
      FieldLog and conversion from domain updates
```

This layout is a possible end state, not the first implementation step.

`NodeManager` can remain the public facade and internally own the registry, latest-value store, and mapping catalog. Callers should not be required to coordinate those components themselves.

Dependency direction should be:

```text
LiquidCAN adapter
    ↓
nodes/domain/application facade
    ↓
domain events
    ├── socket adapter and DTOs
    └── database adapter and models
```

The nodes/domain layer should not import `db::FieldLog` or socket DTOs.

---

## 19. Architectural decisions required before implementation

The following decisions should be made explicitly:

1. Does full “telemetry” contain only telemetry fields, or all known fields including parameters?
2. Does a socket batch preserve every update, or only the latest update per field?
3. Which update sources should the database persist?
4. Should field-get responses be correlated with request IDs, or broadcast?
5. Does `request_field` need a value representation if the response always contains both raw and mapped values?
6. Is `prev_timestamp` only informational, or intended for detecting missed deltas?
7. Should DB history preserve only raw values, or raw and ingestion-time mapped values?
8. How should a mapping projection error be represented?
9. Are node and raw field names allowed to contain `:`?
10. Must numeric node/field IDs remain meaningful across restarts, or must DB queries rely on stable names?
11. Should sequence files always operate in mapped numeric space, or explicitly support raw references?
12. Should parameter values appear in the same socket message as telemetry values?

---

## 20. Staged implementation plan

### Phase 0: Restore a stable baseline

The current branch is in the middle of a refactor and does not compile. Before architectural migration, finish or temporarily revert the partial cross-type changes so each subsequent phase can be tested independently.

Current in-progress issues include:

- `NodeManager` partially constructs `FieldValueSnapshot` where `FieldLog` is still required.
- The new snapshot helper no longer resolves `field` metadata before using it.
- The event enum still carries `FieldLog`.
- The telemetry buffer still has an unstable/incorrect `mpmc::RecvTimeoutError` import.

### Phase 1: Document invariants and behavior

Record and test these invariants:

- Latest state stores decoded typed raw values only.
- Mapping and logical values are derived.
- Raw registered fields remain accessible without mappings.
- Exact update events never require a consumer to re-query latest state.
- Socket and DB batching have separate semantics.

Resolve the product decisions listed above.

### Phase 2: Introduce field identity and resolution types

Add:

- `FieldKey`
- `FieldKind`
- `FieldSelector`
- `ValueRepresentation`
- `FieldDescriptor`

Create direct runtime indexes for raw and mapped names.

Fix unmapped raw access before changing event payloads.

### Phase 3: Bind mappings to registered descriptors

When registration completes:

- Build immutable field descriptors.
- Validate mapping field kind against registered kind.
- Build raw-name and mapped-name indexes.
- Report configured mappings that cannot bind to a registered field.

This eliminates repeated global scans and inconsistent resolution behavior.

### Phase 4: Introduce typed samples and central update application

Add `RawFieldSample` and a projected/domain update type.

Create one `apply_field_sample` path and route:

- Telemetry-group updates
- Successful field-get responses
- Successful parameter confirmations

through it.

Check CAN status values and provide explicit error/result behavior.

### Phase 5: Replace the DB-shaped update event

Change the event payload from `FieldLog` to the typed domain update.

Use `Arc` if the payload is expensive to clone.

Update the dispatcher to derive `EventKind` from a borrowed event rather than cloning for classification.

### Phase 6: Adapt the database worker

Have `db` convert domain updates to `FieldLog`.

Define and test:

- Which sources are persisted
- Whether every sample is retained
- Which stable metadata is stored
- Whether schema changes are required

Keep DB batching lossless unless a different policy is explicitly chosen.

### Phase 7: Adapt socket full snapshots and live events

Use the same projection function for:

- Full current-state snapshots
- Exact live update events

Remove socket re-querying in response to live events.

Convert domain timestamps explicitly to protocol milliseconds.

Align field names and unmapped behavior across nodes, full telemetry, deltas, and field-get responses.

### Phase 8: Add socket-local batching

Implement a non-threaded `TelemetryDeltaBuffer` owned by the socket worker.

Use:

- Latest-per-field `HashMap` if coalescing is desired
- A fixed flush deadline
- An optional batch-size limit
- Explicit shutdown behavior

Do not share this batch with the DB worker.

### Phase 9: Make reconnect behavior deterministic

Define stale-event handling around reconnects and full snapshots.

Prefer a monotonic revision/watermark if clients need continuity guarantees.

Clear pending deltas and avoid sending pre-snapshot events after a current full snapshot.

### Phase 10: Clean up external APIs and DTOs

- Separate cached reads from CAN refresh requests.
- Stop suppressing configuration errors as `None` in control paths.
- Reduce or remove direct `DashMap` exposure.
- Correct protocol examples and field-reference naming.
- Correct sequence schema terminology.
- Add field timestamp to telemetry DTO conversion.
- Decide whether field-get responses should include ID and timestamp.

### Phase 11: Reorganize modules

Only after responsibilities and APIs are stable:

- Move field/domain types out of snapshot/socket/database modules.
- Move socket-specific batching under `socket`.
- Keep mapping as a pure component.
- Keep `NodeManager` as a facade if that remains convenient.

---

## 21. Testing strategy

The refactor should be supported by tests for the architectural invariants, not only individual conversion functions.

### Resolution tests

- Resolve mapped field by mapped name.
- Resolve mapped field by qualified raw name.
- Resolve unmapped field by qualified raw name.
- Request an unmapped raw field.
- Reject unknown node and unknown field distinctly.
- Reject mapping/registration field-kind mismatch.

### Update consistency tests

- A live event contains the exact sample that caused it.
- Receiving A then B cannot cause event A to expose B.
- Full snapshots and live events project the same raw sample identically.
- Stored values are decoded `CanDataValue` variants, not `Raw` bytes.

### CAN response tests

- Failed `FieldGetRes` does not update the cache.
- Successful parameter confirmation updates the cache.
- Failed parameter confirmation produces an error/result and no value update.

### Socket DTO tests

- Field timestamps serialize as milliseconds.
- Mapped and unmapped names follow one rule.
- Full telemetry and delta DTOs use the same field conversion.
- A socket batch coalesces repeated field updates if that is the selected policy.
- Different fields in the same interval are all retained.

### Reconnect tests

- A full snapshot after reconnect is not followed by stale older deltas.
- Pending batch state is cleared or rebased correctly.
- Watermark/revision filtering behaves correctly.

### Database tests

- Every selected source is persisted according to policy.
- Multiple updates to the same field remain separate rows.
- Domain updates convert to the intended stable DB identity.
- Shutdown flushes pending rows.

### Sequence tests

- Invalid field references fail validation rather than appearing temporarily missing.
- Raw and mapped comparisons use the intended representation.
- Sequence schema descriptions match runtime behavior.

---

## 22. Recommended end-state summary

The recommended architecture is:

- **One source of truth:** latest decoded raw samples in the node/value store.
- **One metadata registry:** registered descriptors indexed by IDs, raw names, and mapped names.
- **One pure mapping component:** no mapping worker or mapping-owned value cache.
- **One central update path:** store and project each incoming sample consistently.
- **Self-contained live events:** consumers receive the exact updated sample.
- **Separate adapters:** DB creates `FieldLog`; socket creates JSON DTOs.
- **Separate batching policies:** lossless DB vectors and socket-specific latest-value coalescing.
- **Socket-owned batch lifecycle:** batching and reconnect state remain in the same worker that owns the TCP stream.
- **Explicit access semantics:** cached read, field selection, value representation, refresh request, and write are separate concepts.

The resulting value-location model should be simple:

```text
Latest raw value
    → ValueStore / CanNode.values

Registered field metadata and aliases
    → FieldRegistry / FieldDescriptor

Mapping definitions
    → MappingCatalog

Current mapped/logical value
    → Derived synchronously from latest raw value

Exact live projected update
    → FieldValueUpdated event payload

Historical raw samples
    → Database

Pending live socket delta
    → Socket-owned TelemetryDeltaBuffer
```

The key architectural recommendation is not to add an asynchronous mapping service. Instead, improve identity resolution, use a typed domain update, keep one authoritative raw cache, and move transport-specific batching and DTO conversion to the appropriate consumers.
