<p align="center">
  <img src="./docs/images/logo.png" alt="RustWing" width="120"/>
</p>

<h1 align="center">RustWing</h1>

<p align="center">
  A modular WebSocket foundation for Rust realtime services.
</p>

<p align="center">
  <img alt="Rust" src="https://img.shields.io/badge/Rust-2024-000000?logo=rust&logoColor=white" />
  <img alt="Status" src="https://img.shields.io/badge/status-early--stage-orange" />
  <img alt="License" src="https://img.shields.io/badge/license-see%20LICENSE-blue" />
</p>

<p align="center">
  English | <a href="./README_zh.md">简体中文</a>
</p>

---

RustWing is an early-stage Rust framework for building realtime WebSocket
services. It focuses on the infrastructure that many WebSocket applications
repeat: connection lifecycle, session indexes, heartbeat handling, bounded
outbound queues, user-targeted delivery, and distributed routing.

The project is split into small crates so applications can use the core
connection manager directly, add an Axum WebSocket integration, or plug in
external infrastructure such as Redis when they need multi-node delivery.

## Features

- Session lifecycle management with strongly typed connection type, user, client, session, and node IDs.
- Multi-connection systems with default and per-system connection policies.
- Bounded outbound queues with explicit backpressure behavior.
- User-targeted local delivery and local broadcast.
- Built-in heartbeat acknowledgement and inactive session reaping.
- Optional cluster routing through presence storage and node publishers.
- Adapter bridges for custom infrastructure implementations.
- Axum WebSocket upgrade integration.
- Redis presence, publisher, and subscriber adapters behind the `redis` feature.

## Workspace

| Crate | Purpose |
| --- | --- |
| `rust-wing-core` | Core session, protocol, routing, heartbeat, and manager APIs. |
| `rust-wing-axum` | Axum WebSocket integration built on top of `rust-wing-core`. |
| `rust-wing-adapter` | Adapter contracts, memory adapter and optional Redis, NATS and Kafka backends. |
| `rust-wing-example` | Runnable Axum application and an optional [Warp example](./docs/warp.md) behind the `warp` feature. |

See [Source Architecture](./docs/source-architecture.md) for the current crate and module diagrams.

RustWing keeps public module roots flat where practical. For example, the
core delivery entry lives in `delivery.rs`, and adapter messaging lives in
`messaging.rs`, with internals split into sibling files. This keeps the crate
layout easier to scan than deep `mod.rs` trees.

## Status

RustWing is usable as a foundation, but the public API is still pre-stable.
Expect crate boundaries, configuration names, and adapter details to evolve
before a stable release.

See the [roadmap](./ROADMAP.md) for current priorities, planned milestones, and ideas under consideration.
The [release guide](./docs/release.md) covers compatibility, supported combinations and upgrades.
See the [changelog](./CHANGELOG.md) for unreleased changes.

## Installation

Use the path dependencies below to try the current source. The registry examples
show the workspace version and may not include the latest changes. Check availability before use.

```toml
[dependencies]
rust-wing-core = "0.0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

For Axum integration:

```toml
rust-wing-axum = "0.0.1"
axum = { version = "0.8", features = ["ws"] }
```

For Redis-backed cluster adapters:

```toml
rust-wing-adapter = { version = "0.0.1", features = ["redis"] }
```

When developing inside this repository, use the workspace crates directly:

```toml
rust-wing-core = { path = "rust-wing-core" }
rust-wing-axum = { path = "rust-wing-axum" }
rust-wing-adapter = { path = "rust-wing-adapter", features = ["redis"] }
```

## Quick Start

Create a manager, accept a default-system session, and send a frame to a user:

```rust
use rust_wing_core::{OutboundFrame, RustWing, RustWingConfig};

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
    let wing = RustWing::new(RustWingConfig::default());
    let mut accepted = wing.accept_user("alice").await?;

    let report = wing
        .send_to_user("alice", OutboundFrame::text("hello"))
        .await?;

    assert_eq!(report.local_sessions, 1);
    assert_eq!(report.remote_nodes, 0);

    if let Some(frame) = accepted.outbound.recv().await {
        println!("queued frame: {:?}", frame.kind);
    }

    Ok(())
}
```

## Axum Usage

Authenticate the request in your application, build an `Identity`, then hand the
upgraded socket to RustWing:

```rust
use axum::{
    extract::{ws::WebSocketUpgrade, State},
    response::Response,
    routing::get,
    Router,
};
use rust_wing_axum::upgrade;
use rust_wing_core::{Identity, RustWing, RustWingConfig};

async fn ws_handler(ws: WebSocketUpgrade, State(wing): State<RustWing>) -> Response {
    let identity = Identity::default_connection("alice").with_client("browser");
    upgrade(ws, wing, identity)
}

fn app() -> Router {
    let wing = RustWing::new(RustWingConfig::default());

    Router::new()
        .route("/ws", get(ws_handler))
        .with_state(wing)
}
```

Use `upgrade_with_handler` when your application needs to process non-heartbeat
client messages. Implement `AxumMessageHandler` and keep business authentication,
authorization, and payload validation in your application layer.

When the WebSocket module must authenticate against another service, provide an
`AxumAuthenticator`. Authentication runs before the WebSocket upgrade; failures
return HTTP responses and do not create sessions:

```rust
use async_trait::async_trait;
use axum::{
    extract::{ws::WebSocketUpgrade, State},
    http::{HeaderMap, Uri},
    response::Response,
};
use rust_wing_axum::{
    AxumAuthContext, AxumAuthError, AxumAuthenticator, NoopAxumMessageHandler,
    upgrade_with_auth,
};
use rust_wing_core::{Identity, RustWing};

struct TokenAuth;

#[async_trait]
impl AxumAuthenticator for TokenAuth {
    async fn authenticate(&self, context: AxumAuthContext) -> Result<Identity, AxumAuthError> {
        let token = context
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AxumAuthError::unauthorized("missing authorization"))?;

        let user_id = verify_token(token).await?;
        Ok(Identity::default_connection(user_id).with_client("browser"))
    }
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    uri: Uri,
    State(wing): State<RustWing>,
) -> Response {
    upgrade_with_auth(
        ws,
        wing,
        AxumAuthContext { headers, uri },
        TokenAuth,
        NoopAxumMessageHandler,
    )
    .await
}
# async fn verify_token(_token: &str) -> Result<String, AxumAuthError> { Ok("alice".into()) }
```

WebSocket upgrade helpers check readiness after successful authentication.
An already-unready runtime returns HTTP 503 without a 101 response or a session;
authentication failures retain their authenticator status. Admission checks again
after upgrade. If readiness changes after preflight, the upgraded connection
receives Close 1013 (try again later). Other admission failures use Close 1011
without exposing internal error details to the client.

Authentication helpers now have a ten-second default deadline and return 504 on
timeout. Authentication 5xx statuses are retained with a generic response body.
Use `AxumAuthPolicy` and `upgrade_with_auth_policy` for explicit Origin allowlists
and custom deadlines. See [Authentication and integration reference](./docs/authentication.md)
for the rules and a runnable example separating user and administrative routes.
The original default example remains demo authentication.

## Warp integration example

The [Warp gateway](./rust-wing-example/examples/warp_gateway/main.rs) uses `rust-wing-core`
directly for sessions and routing. It checks the user token and Origin before upgrading,
provides authenticated session lookup and administrative push, and drains connections
on shutdown. See the [Warp guide](./docs/warp.md) for configuration and requests.

## Heartbeat Protocol

The Axum integration and the Warp example share `RustWing::try_handle_heartbeat_text`
for JSON heartbeats. A client can send the following text frame.

```json
{
  "type": "heartbeat",
  "event": "client_report",
  "data": {
    "client_time": 1716000000000
  }
}
```

RustWing replies with a `heartbeat_ack` message that includes the echoed client
timestamp, server heartbeat timestamp, configured heartbeat interval, and
configured timeout.

## Connection Systems

RustWing defaults to `ConnectionPolicy::UniqueClient`, which keeps one active
session per `(connection_type, user_id, client_id)` tuple. Different connection
systems can keep the same user and client identifiers online without replacing
each other, which is useful when one application has multiple authentication
systems such as user, admin, and game gateways.

When an application only has one connection system, use the default helpers.
They still store routes with `connection_type = "default"` internally:

```rust
use rust_wing_core::Identity;

let identity = Identity::default_connection("alice").with_client("browser");

wing.send_to_user("alice", frame).await?;
wing.send_to_client("alice", Some("browser"), frame).await?;
wing.broadcast(frame).await?;
```

Use `ConnectionPolicy::UniqueUser` when one user may only keep one connection,
or `ConnectionPolicy::MultiSession` when repeated connections from the same client
should all remain active. Use the config helpers to set the common policy and
override specific connection systems:

```rust
use rust_wing_core::{ConnectionPolicy, RustWing, RustWingConfig};

let wing = RustWing::new(
    RustWingConfig::default()
        .with_default_connection_policy(ConnectionPolicy::UniqueClient)
        .with_connection_policy("game", ConnectionPolicy::MultiSession),
);
```

Delivery targets are independent from the connection policy:

- `send_to_user(user_id, frame)` sends to the default connection system.
- `send_to_client(user_id, client_id, frame)` sends to one default-system client slot.
- `broadcast(frame)` broadcasts to the default connection system across the cluster.
- `send_to_user_in(connection_type, user_id, frame)` sends to every active session for the user in one connection system.
- `send_to_client_in(connection_type, user_id, client_id, frame)` sends to every active session in one client slot.
- `send_to_session(session_id, frame)` sends to one exact local or remote session.
- `broadcast_in(connection_type, frame)` broadcasts to one connection system across the cluster.
- `broadcast_all(frame)` broadcasts to all local and remote sessions.
- `broadcast_local(frame)` broadcasts only on the current node.

### Rooms and group delivery

Use `join_room(&session, "team")` to join a session and `send_to_room("team", frame).await`
to send to its room. Devices join independently and leave on disconnect. Connection types
isolate rooms with the same name. Sending to several rooms delivers at most once per session.
The [local methods](./rust-wing-example/examples/rooms.rs) stay local when clustering is enabled.
Use `send_to_cluster_room("team", frame).await` to include other nodes. After moving to
another node, a new session needs authorization to join again. See the [room API guide](./docs/rooms.md),
[two-node Redis example](./rust-wing-example/examples/cluster_rooms.rs) and [recovery guide](./docs/cluster-recovery.md).

### Disconnecting sessions

Disconnect targets follow the same default-first naming:

- `disconnect_user(user_id, reason)` disconnects all default-system sessions for one user.
- `disconnect_client(user_id, client_id, reason)` disconnects one default-system client slot.
- `disconnect_session(session_id, reason)` disconnects one exact local or remote session.
- `disconnect_user_in(connection_type, user_id, reason)` disconnects one user in a connection system.
- `disconnect_client_in(connection_type, user_id, client_id, reason)` disconnects one client slot in a connection system.

## External Send API

`rust-wing-axum` can expose a reusable HTTP router for non-Rust business
systems. Always protect this router with a guard in production:

```rust
use rust_wing_axum::{ApiKeySendApiGuard, send_api_router};
use rust_wing_core::RustWing;

fn internal_router(wing: RustWing) -> axum::Router {
    send_api_router(wing, ApiKeySendApiGuard::new("internal-secret"))
}
```

The router provides:

- `POST /send/user`
- `POST /send/client`
- `POST /send/session`
- `POST /broadcast`
- `POST /broadcast/all`
- `POST /disconnect/user`
- `POST /disconnect/client`
- `POST /disconnect/session`
- `POST /systems/{connection_type}/send/user`
- `POST /systems/{connection_type}/send/client`
- `POST /systems/{connection_type}/broadcast`
- `POST /systems/{connection_type}/disconnect/user`
- `POST /systems/{connection_type}/disconnect/client`
- `GET /stats`
- `GET /stats/local`
- `GET /metrics`
- `GET /health/live`
- `GET /health/ready`
- `GET /cluster/nodes`
- `GET /cluster/routes`
- `GET /systems/{connection_type}/routes`

For `/systems/{connection_type}/...` routes, the path overrides the optional
`connection_type` in the JSON body. The system client route uses the same guard
as `/send/client`; omitting `client_id` targets the unnamed client slot.

Send and management APIs preserve typed errors: `RuntimeNotReady` and
`BackendUnavailable` produce HTTP 503, `Timeout` produces HTTP 504, and other
runtime errors retain HTTP 500. Authentication failures keep the status chosen
by the guard.

Management guards have a ten-second deadline; timeouts return 504 and authentication/
authorization 5xx bodies are generic. Empty API-key configuration is denied and
duplicate credential headers return 400. Guards protect administrative APIs as a
group; user-facing target authorization belongs in application handlers. See the
[integration reference](./docs/authentication.md).

User sends, client sends, and cluster broadcasts enqueue ordinary messages locally
before discovering remote targets. If a local session accepted the frame and a
subsequent Presence lookup fails or times out, the core returns
`RustWingError::PartialDelivery { report, source }`, preserving the local enqueue
count and original error. The `Result<DeliveryReport>` method signatures stay the
same; exhaustive matches on `RustWingError` must handle the new variant. When no
local frame was accepted, the original error is returned.

HTTP APIs retain the status associated with the original cause, such as 504 for a
lookup timeout, and return this body for partial delivery:

```json
{
  "error": "partial_delivery",
  "message": "presence user lookup timed out",
  "report": {
    "delivered": 1,
    "local_sessions": 1,
    "remote_nodes": 0,
    "remote_failures": 0
  }
}
```

Here, `remote_failures = 0` means no remote publish was attempted; it does not
establish that all remote targets succeeded or that no remote recipients exist.
Publish failures after successful target discovery still use the existing
`DeliveryReport.remote_failures` field. Successful responses and errors without
local enqueues retain their existing formats.

Do not blindly retry the entire request after partial delivery: local recipients
may receive duplicates. Applications that retry should use business message IDs
and recipient deduplication. The framework does not automatically resend or
promise exactly-once delivery. Local enqueues and remote publishes do not confirm
client receipt or business processing. Future cancellation or an HTTP disconnect
can also prevent callers from receiving progress already made. This rule covers
ordinary messages; Close frames continue through the disconnect workflow, whose
errors do not provide this partial delivery report.

For application acknowledgements, generate a `MessageId` once with `MessageId::generate()`
and reuse it on retries. The [in-memory example](./rust-wing-example/examples/reliable_delivery.rs)
retries only unconfirmed devices after a failed node publish, a lost ACK and a reconnect.
See the [delivery reliability guide](./docs/reliable-delivery.md) for scope and trade-offs.

Health and local diagnostic routes use the router's existing guard. `/health/live`
returns 200 while the HTTP service can respond, even after the core runtime stops.
`/health/ready` returns 200 only when core admission is ready; otherwise it returns
503 with the JSON health snapshot. Both use recently reported lease and subscriber
readiness without actively querying the backend. Maintenance task state is exposed
separately and does not add a new admission rule.

`/metrics` exports local counters and cached health in Prometheus text format under
the same guard. Scrapes do not query cluster backends and remain available while
degraded or draining. A cross-system user reference index avoids scanning sessions.
See [Operational observability](./docs/observability.md) for tracing configuration,
metric semantics, and sample alerts.

`RuntimeHealth` includes `node_subscriber_ready`, `node_lease_healthy`, maintenance
flags, and the latest lease dependency error. Full subscriber state is available
through `DistributedRustWing::health()`; managed runtimes also provide
`subscriber_status()` and `subscriber_stats()` for lifecycle and consumer counters.

`/stats` retains live cluster queries and can fail with the backend. `/stats/local`
uses `stats_snapshot()` without external infrastructure; its `cluster_nodes` and
`cluster_routes` are estimates based on local configuration and connections.
Both snapshots expose these additional local fields:

| Field | Meaning |
| --- | --- |
| `active_transports` | Managed transport tasks not fully released, including closing tasks. |
| `pending_presence_cleanup` | Exact routes awaiting confirmed deletion. |
| `presence_cleanup_retries_total` | Started automatic retries within each cleanup call, excluding that call's initial attempt; cancellation during backoff is not counted. |
| `presence_cleanup_failures_total` | Cleanup calls that exhausted every attempt, not unique failed sessions. |
| `presence_cleanup_last_error` | Latest final failure with its SessionId; retained after recovery, so use the pending gauge for current backlog. |
| `outbound_queue_full_disconnects_total` | Sessions disconnected because of queue saturation, counted once per removal. |
| `maintenance_errors_total` | Failed per-session managed maintenance operations. A failure does not stop the remaining batch. |
| `maintenance_last_error` | Latest maintenance failure with its SessionId, retained after recovery. |

Cumulative counters do not reset on recovery. Cleanup backlog and historical errors
are diagnostic signals and do not independently change admission readiness.

`maintenance_sessions_reaped_total` counts local removals immediately, including
ones whose distributed deletion later fails or is cancelled. Those routes remain
in the pending cleanup queue and can be retried.

External broker messages use the same target model and can also disconnect a
user, a client slot, or an exact session with `disconnect_user`,
`disconnect_client`, and `disconnect_session` targets.

## Protocol Validation and Traffic Metrics

`OutboundFrame::validate()` rejects non-UTF-8 text/close payloads, Ping/Pong
payloads above 125 bytes, and close reasons above 123 UTF-8 bytes. Core delivery
validates before routing or modifying recipients; direct `Session::enqueue` also
validates. Axum conversion returns errors instead of silently replacing invalid
text. The infallible `Session::close` diagnostic path still sanitizes and truncates
its reason to a valid control payload.

Built-in heartbeat messages accept protocol version 1, including the implicit
default version. An unsupported version is rejected before refreshing activity or
generating an acknowledgement; Axum sends Close 1008. Business-message versions
remain application-owned. The send API maps invalid frames and unsupported
versions to HTTP 400.

Traffic totals are shared by every session of one manager and survive session
removal. Both local and detailed statistics endpoints expose:

| Metric | Meaning |
| --- | --- |
| `outbound_frames_enqueued_total`, `outbound_bytes_enqueued_total` | Successful `Session::enqueue` calls and accepted payload bytes, including direct handlers, heartbeat ACKs, and probes. |
| `outbound_frames_failed_total` | Failed `Session::enqueue` calls, including validation and queue rejection. |
| `inbound_frames_accepted_total`, `inbound_bytes_accepted_total` | Messages and payload bytes passing `Session::check_inbound`. |
| `inbound_frames_rejected_total`, `inbound_rate_limited_total` | Failed inbound budget checks and the rate-limited subset. |
| `outbound_frames_written_total`, `outbound_bytes_written_total` | Successful explicit Axum writes and their payload bytes. |
| `outbound_write_failures_total` | Explicit write attempts ending in error, timeout, cancellation, or panic. |

Inbound acceptance means passing resource checks, before business/protocol
validation. Frames here are logical messages, not physical WebSocket fragments.
Bytes exclude framing/TLS overhead. API validation failures before enqueue are
returned to the caller without incrementing queue-attempt counters. Internal
close wakeups are excluded from enqueue counters; explicit close writes are
included in write counters. Pre-admission writes and automatic control replies
flushed by the underlying WebSocket implementation are excluded. Successful sink
completion does not mean client acknowledgement or read receipt.

Custom transport adapters should report each explicit write once through
`Session::record_transport_write(payload_bytes, success)`. Do not report again
when using the built-in Axum integration. Counters use atomic, point-in-time
reads; a snapshot across fields is not a transactional accounting ledger.

## Deployment and Rolling Updates

`wing.start_draining()` irreversibly rejects new sessions and makes readiness
return 503 while existing connections, routes, leases, and subscribers continue
running. Call the managed runtime's `shutdown()` after ingress removal propagates.
`RuntimeStatus` now includes `Draining`; exhaustive downstream matches need a branch.

The example handles Ctrl+C and Unix SIGTERM, waits five seconds for propagation,
then bounds runtime shutdown and HTTP shutdown separately. See the
[deployment guide (Chinese)](./docs/deployment.md) and
[Nginx WSS configuration](./docs/nginx-wss.conf) for budgets, probe authorization,
proxy configuration, and client reconnection responsibilities.

## Resource Limits

`RustWingConfig::limits` configures budgets shared by core sessions and the Axum
transport. Prefer `RustWing::from_config` or `with_cluster_checked` to validate them.

| Setting | Default | Scope |
| --- | --- | --- |
| `max_connections` | 10,000 | Open sessions plus reserved admissions per manager. |
| `max_concurrent_admissions` | 128 | Accept operations, including user-lock waits. |
| `max_message_bytes` | 64 KiB | Inbound and outbound payload limit. |
| `max_queue_bytes` | 4 MiB | Conservative outbound payload budget per session. |
| `inbound_messages_per_second` | 120 | Per-session token capacity and refill per second. |
| `inbound_bytes_per_second` | 1 MiB | Per-session byte token capacity and refill per second. |

```rust
use rust_wing_core::{ResourceLimits, RustWingConfig};

let config = RustWingConfig::default().with_resource_limits(ResourceLimits {
    max_connections: 20_000,
    max_message_bytes: 32 * 1024,
    max_queue_bytes: 1024 * 1024,
    ..ResourceLimits::default()
});
config.validate()?;
# Ok::<(), rust_wing_core::RustWingError>(())
```

The raw Tokio outbound receiver is preserved. Each queue slot reserves the
maximum message size, so its effective capacity is
`min(write_queue_capacity, max_queue_bytes / max_message_bytes)`. Small messages
still consume a whole slot; this bounds payload bytes, excluding allocation
overhead, an in-flight socket write, and TLS/network buffers. All budgets must
be positive, and queue/byte-rate budgets must fit one maximum-size message.

Admission overload returns `CapacityExceeded` immediately. Session slots are
released on closure or rollback even if old handles remain alive. A full manager
also rejects replacement attempts before closing the existing session. This
limit excludes closing sockets, HTTP handshakes, authentication, and other manager
instances; use gateway/application limits for those resources. The default is
an admission policy, not a measured capacity claim.

Oversized sends return `MessageTooLarge` before routing and leave recipients
connected. Axum sets WebSocket message/frame size limits and charges text,
binary, Ping, and Pong traffic before activity refresh or application callbacks.
The two continuously refilling token buckets allow an initial burst equal to
their capacities. Excess traffic closes the connection; detected rate violations
use close code 1008. Custom transports should call `Session::check_inbound` once
per received message. These are connection-local limits, not per-user quotas.
The HTTP send API maps oversized payloads to 413, rate errors to 429, and admission
capacity errors to 503.

Async local fanout queues healthy recipients before waiting for failed-session
presence cleanup, with at most 16 cleanup tasks per call. Cancellation retains
unfinished routes for `retry_presence_cleanup`; the call still waits for cleanup
before returning, and remote publishing follows this local phase.

## Cluster Routing

Cluster routing is opt-in. When enabled, RustWing registers live routes in a
presence store and publishes cross-node envelopes through a node publisher.

Each node publish has a 10-second deadline. A timeout counts as a failed publish;
multi-node delivery continues to the remaining nodes and reports it through
`remote_failures`. Each data fanout publishes to at most 16 nodes concurrently;
cancelling the fanout aborts its in-flight publish tasks. This is a per-node bound,
not a total broadcast deadline. Disconnect operations still process exact routes
sequentially. A timed-out backend operation may still have published remotely;
the core does not retry it automatically.

Route claims, refreshes, lookups, and remote-route removals each have a 10-second
backend deadline. A failed or timed-out admission rolls back local state and
queues exact-route cleanup. Custom stores must order writes that survive future
cancellation before subsequent exact-session removal, and refreshes must never
recreate a removed route. These deadlines bound individual backend calls, not
an entire multi-route operation or time waiting for an admission lock. Axum
rechecks closure after activity refresh so a fenced session does not dispatch
the triggering business message or heartbeat acknowledgement.

For in-process tests or local experiments:

```rust
use rust_wing_core::cluster::NoopPublisher;
use rust_wing_core::{
    Cluster, ClusterConfig, MemoryPresenceStore, RustWing, RustWingConfig,
};

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
    let wing = RustWing::with_cluster_checked(
        RustWingConfig {
            cluster: ClusterConfig {
                enabled: true,
                ..ClusterConfig::default()
            },
            ..RustWingConfig::default()
        },
        Some(Cluster::new(MemoryPresenceStore::new(), NoopPublisher)),
    )
    .await?;

    Ok(())
}
```

For Redis-backed routing, prefer the managed runtime from the adapter crate. It
creates the Redis presence store, node publisher, and subscriber task for the
current node, then exposes a regular `RustWing` handle:

```rust
use rust_wing_adapter::redis_rust_wing_from_config;
use rust_wing_core::{OutboundFrame, RustWingConfig};

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
    let redis_url = "redis://127.0.0.1:6379";
    let runtime = redis_rust_wing_from_config(
        RustWingConfig::default().with_node_id("node-a"),
        redis_url,
    )
    .await?;

    let wing = runtime.wing_clone();
    wing.send_to_user("alice", OutboundFrame::text("hello")).await?;

    // On graceful shutdown:
    runtime.shutdown().await?;

    Ok(())
}
```

Route storage and the node-to-node message channel are intentionally separate.
For a managed Redis-presence runtime with a selectable transport, use
`DistributedRustWing`. It starts the matching subscriber and shuts down both
the subscriber and core runtime through one handle:

```rust
use rust_wing_adapter::{
    DistributedRuntimeConfig, DistributedRustWing, NatsPublisherConfig,
    RedisPresenceConfig,
};
use rust_wing_core::RustWingConfig;

# async fn build() -> rust_wing_core::Result<()> {
let runtime = DistributedRustWing::connect(
    RustWingConfig::default().with_node_id("node-a"),
    DistributedRuntimeConfig::new(
        RedisPresenceConfig::new("redis://127.0.0.1:6379"),
        NatsPublisherConfig::from_urls([
            "nats://nats-1:4222",
            "nats://nats-2:4222",
        ]),
    ),
)
.await?;

let wing = runtime.wing_clone();
// Use wing for WebSocket sessions and delivery.

runtime.shutdown().await?;
# Ok(())
# }
```

Enable the `redis` feature plus the selected `redis`, `nats`, or `kafka`
transport feature. Redis always stores presence and node leases. Replace the
NATS configuration above with `RedisPublisherConfig` or `KafkaPublisherConfig`
to select another transport. Kafka is currently available only on non-Windows
targets.

Use `rust_wing_from_adapters` when an application needs manual subscriber
lifecycle control or custom middleware:

```rust
use rust_wing_adapter::{
    NatsNodePublisherAdapter, NatsNodeSubscriberAdapter, NatsPublisherConfig,
    RedisPresenceAdapter, RedisPresenceConfig, rust_wing_from_adapters,
};
use rust_wing_core::RustWingConfig;

# async fn build() -> rust_wing_core::Result<()> {
let presence = RedisPresenceAdapter::connect(
    RedisPresenceConfig::new("redis://127.0.0.1:6379")
).await?;
let nats = NatsPublisherConfig::from_urls([
    "nats://nats-1:4222",
    "nats://nats-2:4222",
]);
let publisher = NatsNodePublisherAdapter::connect(nats.clone()).await?;
let subscriber = NatsNodeSubscriberAdapter::connect(nats).await?;

let wing = rust_wing_from_adapters(
    RustWingConfig::default().with_node_id("node-a"),
    presence,
    publisher,
).await?;
let subscriber = subscriber.spawn_current_node(wing.clone());

// On graceful shutdown:
subscriber.shutdown().await?;
wing.shutdown().await?;
# Ok(())
# }
```

Enable the `redis` and `nats` features for this manual composition. Kafka offers the
same `KafkaNodePublisherAdapter` / `KafkaNodeSubscriberAdapter` split on
non-Windows targets. Kafka uses one topic per `NodeId` and a fresh consumer group for each subscription; the
broker must allow automatic topic creation or the node topics must be created
before startup. Kafka-backed nodes must use `NodeId` values containing only
ASCII letters, digits, `.`, `_`, or `-`; generated node ids already satisfy
this requirement.

If an application needs separate Redis key prefixes, channel prefixes, or manual
subscriber lifecycle control, it can still use
`redis_cluster_parts_from_config(...)` to assemble the cluster and subscriber
explicitly.

Kafka node topics provide live transport. Each subscription generates a unique
consumer group, starts with `auto.offset.reset=latest`, and saves no checkpoints.
Records published before startup, including old Close frames, are not replayed
to new sessions reusing a NodeId. Restarting a subscription on the same manager
also skips downtime backlog. Depend on this channel only after subscriber readiness.
Disconnects, reassignment, and restarts can lose messages; applications needing
offline recovery should store messages separately and fetch them after reconnect.
The full group name, including prefix, NodeId, and generated suffix, is limited
to 249 bytes by validation.

Kafka external business consumers instead disable automatic commits and offset
storage, process records sequentially, and synchronously commit the exact record's
`offset + 1` only after at least one target accepted it and `remote_failures == 0`.
Synchronous commits run in blocking tasks outside the Tokio executor. Missing
payloads, decode errors, zero recipients, delivery errors, partial remote failures,
and commit failures stop the entire consumer task. Errors identify the topic,
partition, and offset. No subsequent record or prefetched offset is committed.
Broker consume errors also stop the worker.

Retain the handle returned by `spawn_kafka_external_message_consumer(...)` and
observe failures with `handle.join().await`. After repair, restart with the same
`group_id` to resume from the last confirmed position; with no checkpoint, consumption
starts at the earliest retained record. Invalid records require operator repair
or an explicit offset adjustment. The framework neither skips them automatically
nor creates dead-letter queues. Dropping the handle, calling `stop()`, or cancelling
`join()` aborts consumption.

Confirmation depends on gateway enqueue/publish reports, not client receipt or
business processing. Reports do not enumerate locally rejected sessions. Partial
delivery or uncertain commit outcomes can cause duplicates after restart; use
business message IDs and deduplication. `stats().snapshot().delivered` counts gateway
acceptance even if a subsequent commit fails; `join()` reports commit failures.
Kafka retention, offset expiry, and group changes limit recovery. This is not an
end-to-end at-least-once or exactly-once guarantee.

Redis presence and Redis node messaging support standalone, Cluster, and
Sentinel deployments through `RedisDeployment`:

```rust
use rust_wing_adapter::{
    RedisDeployment, RedisPresenceConfig, RedisPublisherConfig,
    RedisSentinelConfig,
};

let cluster = RedisDeployment::cluster([
    "redis://redis-1:6379",
    "redis://redis-2:6379",
    "redis://redis-3:6379",
]);
let cluster_presence = RedisPresenceConfig::from_deployment(cluster.clone());
let cluster_publisher = RedisPublisherConfig::from_deployment(cluster);

let sentinel = RedisDeployment::sentinel(
    RedisSentinelConfig::new(
        ["redis://sentinel-1:26379", "redis://sentinel-2:26379"],
        "mymaster",
    )
    .with_redis_credentials("default", "password"),
);
let sentinel_presence = RedisPresenceConfig::from_deployment(sentinel.clone());
let sentinel_publisher = RedisPublisherConfig::from_deployment(sentinel);
# let _ = (cluster_presence, cluster_publisher, sentinel_presence, sentinel_publisher);
```

All v3 presence keys share one Redis Cluster hash slot so multi-key route
updates remain atomic. User routing keys include the connection type's UTF-8 byte
length, keeping pairs such as `("a:b", "c")` and `("a", "b:c")` separate. The
session index replaces cluster-wide `SCAN`; this prioritizes correctness and
failover over sharding presence data across slots.

The v3 presence namespace does not read or migrate v2 keys. Stop all old nodes
before starting the upgraded cluster and reconnect clients; v2 and v3 nodes must
not run together. Existing v2 Redis data is not deleted automatically.

Every `RustWingConfig::default()` generates a `node-<UUID v7>` identifier. Set
`node_id` explicitly with `with_node_id(...)` when a stable, readable value is
needed, or use `RustWingConfig::from_env()` to let `RUST_WING_NODE_ID` override
the generated value:

```rust
let wing = RustWing::new(RustWingConfig::from_env());
```

Recommended values:

| Environment | Recommended `node_id` |
| --- | --- |
| Kubernetes | Pod name, for example `rust-wing-ws-0` or the Deployment pod name. |
| Docker Compose | Container hostname or container name. |
| Bare metal | `hostname:port`, so multiple instances on one host stay distinct. |
| Cloud VM | Instance id plus port when available. |
| Local development | Use the generated default unless a stable name is useful. |

Use `RustWing::with_cluster_checked(...)` or an adapter-managed runtime for
clustered startup. Cluster startup always registers and refreshes a short-lived
node lease, whether the `node_id` was generated or configured, and returns an
error when the same value is already owned by another live instance. Broadcast
routing only uses nodes with an active lease, so stale node records do not
receive new cluster envelopes.

Lease renewal is scheduled every third of `cluster.node_lease_ttl`: the default
`30s` TTL uses `10s` intervals, while a `60ms` TTL uses `20ms` intervals. Choose
a TTL that allows for backend latency and task scheduling delays.

Each lease registration or renewal waits at most one renewal interval. A failed
or timed-out renewal makes the runtime unready; a confirmed renewal restores it.
Readiness also checks a conservative expiry measured from the start of the last
confirmed write, so a delayed worker cannot keep an expired lease healthy.
Shutdown interrupts an in-flight renewal without waiting for its timeout.

Checked core startup and managed subscriber setup roll back acquired resources
on failure. Cancelling either future schedules cleanup with the normal bounded
shutdown deadline. This needs the Tokio runtime to remain alive; if cleanup
cannot finish, the lease TTL remains the fallback. Explicit startup failures
retain both the original error and any rollback failure. Custom presence stores
must order lease writes that continue after cancellation before owner-matched
unregistration, so a late write cannot recreate a cleaned-up lease.

Stored routes are bound to the runtime instance that owned the node lease at
registration. When another instance takes over the same `NodeId`, old routes
cannot be located or refreshed, and the old instance cannot claim new routes.
Legacy Redis routes without instance ownership metadata are treated as expired;
upgrade all nodes together and reconnect clients.

Custom `PresenceStore` and `PresenceStoreAdapter` implementations should override
`claim_for_instance` and `touch_for_instance` to check lease ownership atomically
with the route operation. Their defaults preserve compatibility with existing
implementations; full instance fencing requires backend support. Both built-in
memory stores and Redis implement these checks.

Built-in node subscribers synchronize startup, reconnect, failure, and stop
states with core admission. Handles obtained through `wing_clone()` also reject
new sessions while the subscriber is unavailable and accept them after recovery.
Custom subscribers should report readiness through `set_node_subscriber_ready(...)`.

Call `shutdown().await` during graceful service shutdown to drain in-flight
admissions, unregister local sessions, and release the node lease. Admissions
that have not completed when shutdown begins are rolled back with a not-ready
error:

```rust
let closed = wing.shutdown().await?;
```

`shutdown()` has a default 10-second deadline. Use `shutdown_with_timeout(Duration)`
to choose a deadline for the entire core shutdown. Success waits for managed Axum
transports to exit. Timeout aborts remaining transports and returns
`RustWingError::Timeout`. Cleanup failures and timeouts leave the runtime in
`Stopping`, so shutdown can be retried. Managed distributed runtimes allow an
additional 10 seconds to stop their node subscriber after core shutdown.

Axum data and outgoing Close frame writes have a 10-second deadline. A received
client Close flushes the queued protocol response within one second, including
sink-lock contention. After sending Close, the server waits at most one second
for the peer acknowledgement before cancelling the remaining reader and cleaning
up. Closing sessions no longer dispatch new business messages or framework
heartbeats.

Custom integrations can use `spawn_session_transport` to manage the entire transport lifetime. Normal
return unregisters the session; cancellation or panic closes it and schedules
exact-route cleanup. An explicit `unregister_with_cause` keeps its original cause
and automatic cleanup does not repeat the disconnect event.

Core shutdown waits for managed transports, drains late pending route cleanups,
and then releases its node lease. Deferred workers do not requeue removals that
already completed. Failed cleanup remains retryable and shutdown reports an error
instead of success. Call `shutdown()` explicitly to confirm external route cleanup;
dropping handles does not guarantee completion of asynchronous cleanup.

Each presence-removal call makes at most three attempts, with a one-second deadline per
attempt and 50/100-millisecond retry delays. Local closure and disconnect events
do not wait for backend deletion. Failed or cancelled cleanups remain available
through `pending_presence_cleanup_count()` and `retry_presence_cleanup().await`.
Retries do not repeat disconnect events, and the final backend error is returned
through `Result`.

With `maintenance.enabled`, clustered runtimes also retry retained routes in an
independent maintenance loop. Each pass scans at most
`min(maintenance.max_cleanup_per_tick, 16)` entries and starts no more than 16
backend cleanup tasks. A fixed scan-cycle endpoint prevents continuous arrivals
from postponing older routes. Automatic attempts skip busy routes; explicit
retries and shutdown wait on the same per-route lock so deletion is serialized.
Cancellation releases that lock and retains the cleanup obligation.

The first deferred wait uses `maintenance.interval` (default 15 seconds), clamped
between 1 millisecond and 5 minutes. After an unsuccessful or cancelled cleanup
round, the deferred wait doubles, up to 5 minutes. Actual attempts also depend on
the scan interval and backlog; this is not a recovery deadline. Manual retry and
shutdown bypass this backoff. Disabling maintenance disables automatic replay.
Monitor the pending-cleanup gauge and existing failure counters for prolonged
outages. Shutdown cancels both maintenance loops before draining remaining work.

Session inactivity and probe expiry use a monotonic clock. System-clock changes
do not affect these decisions; snapshots and heartbeat acknowledgements retain
their existing Unix-millisecond timestamps.

Cancelling the `accept(...)` future immediately closes and removes its unfinished
local session and schedules exact-session route deletion without a `Connected`
event. Failed deletion remains in the pending cleanup list. Custom backends whose
writes can outlive a cancelled future should order subsequent exact-session
removal after those writes. Unconfirmed remote state still requires cleanup
retries and route TTL recovery.

External consumer `delivered` counts requests with at least one accepted target
and no reported remote publish failure. Empty reports and partial remote failures
count toward `deliver_failed`; the original `DeliveryReport` is still returned.
Queue acceptance and remote publication do not imply a client ACK. Redis node
publication fails when the channel has no subscribers.

Maintenance uses an additional ordered session-id index to seek directly to the
next batch. Each cycle has a fixed endpoint, so continuous arrivals cannot
indefinitely postpone revisiting existing sessions. Index reads cost roughly
`O(log N + B)` per batch and the additional index uses `O(N)` memory.

Broadcast discovers distinct destination nodes through
`PresenceStore::broadcast_nodes` or the corresponding adapter method. The default
implementation supports existing stores. Redis scans its existing session index
with `SSCAN`, then reads routes and node leases with `MGET` batches of at most 256
keys. `SSCAN COUNT` is a pagination hint, not a strict response-size limit.
Broadcast retains only node-instance candidates; full status queries still
return all live routes. This reduces network round trips but still scans in
proportion to session count. Paginated reads are not atomic snapshots during
concurrent changes.

## Configuration

| Field | Default | Purpose |
| --- | --- | --- |
| `node_id` | Generated `node-<UUID v7>`, or `RUST_WING_NODE_ID` via `from_env()` | Identifies the current server node. |
| `heartbeat_interval` | `30s` | Heartbeat interval reported to clients. |
| `heartbeat_timeout` | `90s` | Inactivity window before a session can be reaped. |
| `write_queue_capacity` | `64` | Bounded outbound queue size per session. |
| `default_connection_policy` | `UniqueClient` | Controls how sessions coexist when a connection system has no override. |
| `connection_policies` | empty | Overrides the policy for specific connection systems. |
| `cluster.enabled` | `false` | Enables presence registration and remote routing when adapter dependencies are injected. |
| `cluster.route_ttl` | `90s` | Lifetime for distributed route records. |
| `cluster.node_lease_ttl` | `30s` | Lifetime for duplicate-node protection leases. |

`RustWingConfig::normalized()` replaces empty or zero values with safe defaults.
`from_config(...)` and `with_cluster_checked(...)` normalize and validate settings,
including Tokio channel capacity limits, before creating the manager. Use these
checked constructors when configuration comes from application input.
The managed Redis and distributed runtimes enable cluster routing and validate
all supplied settings before opening backend connections.
`rust-wing-core` does not choose Redis, Kafka, NATS, or memory backends by configuration. Distributed routing and node messaging are injected through `rust-wing-adapter`, so route storage and the message channel can be composed independently.

## Development

This repository uses a Cargo workspace:

```bash
cargo fmt --all
cargo check --workspace
cargo test
```

Run feature-specific tests when working on infrastructure adapters:

```bash
cargo test -p rust-wing-adapter --features redis
cargo test -p rust-wing-adapter --features nats
cargo test -p rust-wing-adapter --features kafka
```

Run the real-socket Axum integration tests independently with:

```bash
cargo test -p rust-wing-axum --test websocket
```

These tests bind only ephemeral `127.0.0.1` ports and stop their test servers on
completion or assertion failure. They cover upgrade rejection, authentication,
Ping/Pong, heartbeats, business messages, closing handshakes, and abrupt disconnects.

Run bounded load smoke tests with `cargo test -p rust-wing-core --test load`.
They cover 512 concurrent sessions with mixed queue consumption and shutdown of
256 managed transports, including route cleanup. They assert correctness rather
than throughput or production capacity.

For real WS measurements, the separate `capacity` example covers echo, broadcast,
and idle connections, reporting connection readiness, P50/P95/P99, server CPU/RSS,
and cleanup. See [Performance and capacity baseline](./docs/performance.md) for
build commands, parameters, report semantics, and staged experiments. Large runs
are explicit; CI checks only small-scale correctness without performance thresholds.

Real broker tests are ignored by default. Configure dedicated test instances
before running them, for example in PowerShell:

```powershell
$env:RUST_WING_TEST_REDIS_URL = 'redis://127.0.0.1:6379'
cargo test -p rust-wing-adapter --features redis --test broker_lifecycle -- --ignored --skip redis_sentinel_recovers_after_promotion
cargo test -p rust-wing-adapter --features redis --lib -- --ignored
$env:RUST_WING_TEST_NATS_URL = 'nats://127.0.0.1:4222'
cargo test -p rust-wing-adapter --features nats --test broker_lifecycle -- --ignored
```

Redis and NATS socket-loss tests require standalone plaintext TCP instances.
An ephemeral loopback proxy disconnects only the test's sockets. The tests cover
admission, reconnection and delivery. Redis scenarios also cover migration after
lease loss, delivery between managed nodes and reuse of a released node ID.
The proxy has a local test that runs without a broker. The separate
[Sentinel scenario](./docs/cluster-recovery.md) requires a dedicated deployment and manual promotion.

On a non-Windows host, set `RUST_WING_TEST_KAFKA_BROKERS` and run
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_restarts_and_delivers -- --ignored`.
This checks consumer restart and delivery. Broker outage recovery is a separate
operator-controlled test: run
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_recovers_after_operator_outage -- --ignored --nocapture`,
then stop and restart the dedicated test broker when prompted. It checks admission
degradation and idle recovery before publishing the next message. Kafka metadata can redirect
connections, so the Redis/NATS proxy test does not provide equivalent fault injection.
Kafka tests require topic auto-creation and leave uniquely scoped
`rust-wing-test.node-*` topics and consumer groups for test-instance cleanup.
TLS, clustered broker failover, and production-scale capacity require separate
environment validation.

Kafka checked subscriber startup waits at most 15 seconds for readiness.
Readiness uses one-second librdkafka statistics: a steady non-empty assignment,
active known partitions, and live connections to their fetch brokers. Rebalance
and error callbacks close admission; buffered messages cannot override that state.
An empty topic can become ready without a business message. Node topics must be
precreated or the broker must allow auto-creation; the node consumer enables its
client-side auto-creation setting.

On non-Windows hosts, `cargo test -p rust-wing-adapter --features kafka --test kafka_readiness`
uses a temporary native mock cluster to check idle assignment, outage, and
message-free recovery. It needs no external Kafka instance, but covers only the
mock protocol implementation. `.github/workflows/ci.yml` runs default and all-feature
tests plus independent adapter feature checks on Windows and Linux. The Linux
job builds and tests the native Kafka implementation; Windows checks its explicit
unsupported surface. These jobs run after the workflow is pushed to GitHub.

Also on non-Windows hosts, run
`cargo test -p rust-wing-adapter --features kafka --test kafka_delivery` to verify
exact committed offsets, same-group restart after delivery failure, retention of
an invalid first record, and skipping old messages and Close frames when reusing
a NodeId. These tests use the native mock cluster. Windows excludes native tests
and runs portable delivery/commit-order and handle-lifecycle tests instead.
When `RUST_WING_TEST_KAFKA_BROKERS` is set, the same assertions run against that
dedicated real broker instead of the mock. Topic-creation permission is required;
each run creates unique `rust-wing-test.*` topics for the test environment to clean up.

The independent Linux `brokers` CI job starts disposable Redis 7.4.2, NATS 2.10.26,
and Kafka 3.9.1 services. It exercises Redis route takeover and pagination,
Redis/NATS socket-loss recovery, two-node delivery and NodeId reuse across all
three transports, Kafka checkpoint recovery and historical-message isolation,
and idle readiness recovery after stopping the real Kafka service. Services have
startup checks and broker logs are printed on failure. The job explicitly runs
the selected ignored tests without external accounts or credentials; it executes
on GitHub after the workflow is pushed.

For the two-node NATS/Kafka tests in `distributed_transports`, configure the Redis
and corresponding broker environment variables, then run:

```sh
cargo test -p rust-wing-adapter --features redis,nats --test distributed_transports -- --ignored
# Kafka requires a non-Windows host
cargo test -p rust-wing-adapter --features redis,kafka --test distributed_transports -- --ignored
```

The Kafka outage test still supports the manual procedure above. CI instead uses
`.github/scripts/kafka-outage.sh` to control one dedicated disposable container.
On Linux, set `KAFKA_CONTAINER` to its container ID and
`RUST_WING_TEST_KAFKA_BROKERS`, then run the script with Bash. Phase files under
`RUST_WING_TEST_KAFKA_CONTROL_DIR` coordinate the test and controller: the broker
is restarted only after the test observes degraded admission. On failure the
script also attempts to restore the container and terminate the test process.
Do not point this script at shared or production Kafka. This automation covers
standalone plaintext services, not TLS, clustered failover, or production capacity.

## Contributing

Contributions are welcome while the project is still small and easy to shape.
Please keep changes focused, include tests for behavior changes, and run
formatting before opening a pull request.

Useful contribution areas:

- Examples for real applications.
- Additional web framework integrations.
- More production-oriented Redis documentation.
- Tracing, metrics, and operational hooks.
- Measuring delivery failures and recovery times during Redis failover.

## Security

RustWing manages connection infrastructure, not application trust. Applications
should authenticate WebSocket requests before creating an `Identity`, validate
all business payloads, and enforce authorization before sending user-targeted
messages.

## License

This project is licensed under the terms in [LICENSE](./LICENSE).

