<p align="center">
  <img src="./docs/images/logo.png" alt="RustWing" width="120"/>
</p>

<h1 align="center">RustWing</h1>

<p align="center">
  WebSocket session management and distributed routing for Rust.
</p>

<p align="center">
  <img alt="Rust" src="https://img.shields.io/badge/Rust-2024-000000?logo=rust&logoColor=white" />
  <img alt="Status" src="https://img.shields.io/badge/status-pre--1.0-orange" />
  <img alt="License" src="https://img.shields.io/badge/license-see%20LICENSE-blue" />
</p>

<p align="center">
  English | <a href="./README_zh.md">简体中文</a>
</p>

---

RustWing manages WebSocket sessions and routes messages to users, devices, rooms and service nodes. Embed the core in a Tokio application or expose an Axum gateway to other services.

**Workspace `0.0.1` · Pre-1.0.** Public APIs may change. The [roadmap](./ROADMAP.md) tracks remaining validation. See [unreleased changes](./CHANGELOG.md) and the [upgrade guide](./docs/release.md) before migrating.

[Quick start](#quick-start) · [Install](#installation) · [Examples](#examples) · [Routing](#message-delivery) · [Cluster](#cluster-routing) · [Documentation](#documentation)

## Features

- **Sessions.** Isolate connection types, choose a login policy per type and observe connect and disconnect events.
- **Delivery.** Target a user, device or session. Send to several rooms once per session, exclude a sender or broadcast across connection types.
- **Connection limits.** Bound queues, message sizes and inbound rates. Probe idle connections and disconnect slow consumers.
- **Cluster routing.** Store routes and node leases in Redis. Choose Redis Pub/Sub, NATS or Kafka for node messages.
- **Operations.** Monitor readiness, Prometheus metrics and `tracing` events. Drain new connections before shutdown.

For example, a notification service can reach all of Alice’s devices, a chat service can exclude her sending session, and a game can keep its own login policy. Your application authenticates users, authorizes each operation and stores business data.

## Quick Start

**1. Start the local Axum example.** Use stable Rust with Edition 2024 support. From the repository root, run the following command. The default build needs no external services.

```sh
cargo run --locked -p rust-wing-example
```

**2. Open [the local gateway](http://127.0.0.1:3000/) in a browser.** In that page’s developer console, connect as Alice and send a text frame.

```js
const socket = new WebSocket("ws://127.0.0.1:3000/ws?user=alice&client=browser");
socket.onmessage = ({ data }) => console.log(data);
socket.onopen = () => socket.send("hello");
```

**3. Wait for the `echo` event** with `data.text` equal to `hello`. In the same console, inspect the session and push a message over HTTP.

```js
console.log(await (await fetch("/sessions/alice")).json());
const response = await fetch("/send/user", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ user_id: "alice", message: "Order shipped" })
});
console.log(response.status, await response.text());
```

With one Alice session, expect HTTP 200, `local_sessions: 1` and a separate WebSocket message `Order shipped`. Run `socket.close()` and press Ctrl+C in the server terminal when finished.

> **Local demo only.** The demo trusts `user` or `x-user-id` and enables `MultiSession`. With no configured key, management routes are open. If `RUST_WING_SEND_API_KEY` is set to a nonblank value, use a trusted HTTP client with the matching `x-api-key` for the POST. Keep administrative credentials out of browser code. See [authentication](./docs/authentication.md) before deployment.

## Architecture

```mermaid
flowchart TB
    App["Application"] --> Axum["Axum WebSocket / HTTP"]
    App --> Warp["Warp example"]
    App --> Core["RustWing Core"]
    Axum --> Core
    Warp --> Core
    External["NATS / Kafka ExternalMessage"] --> Core
    Core --> Queue["Session queue"] --> Writer["WebSocket writer"]
    Core -.-> Presence["PresenceStore"] --> Redis["Redis routes and leases"]
    Core -.-> Publisher["NodePublisher"] --> Transport["Redis Pub/Sub / NATS / Kafka"]
    Transport --> Remote["Remote subscriber"] --> Local["Remote node's local sessions"]
```

Each node owns its sockets. `RustWing` clones share the same registry, rooms and lifecycle. The core defines the cluster contracts. Adapters supply the implementations when clustering is enabled.

| Crate | Responsibility |
| --- | --- |
| [rust-wing-core](./rust-wing-core/README.md) | Sessions, routing, rooms, protocol, maintenance and cluster contracts |
| [rust-wing-axum](./rust-wing-axum/README.md) | Axum 0.8 upgrades, authentication hooks, handlers and HTTP routes |
| [rust-wing-adapter](./rust-wing-adapter/README.md) | Memory adapters, Redis, NATS, Kafka and managed distributed runtimes |
| [rust-wing-example](./rust-wing-example/src/main.rs) | Runnable examples including Warp 0.4, excluded from publication |

### Feature matrix

| Capability | Standalone | Cluster |
| --- | --- | --- |
| Login policy, user, client and session targeting | Local registry | Local registry and shared routes |
| Room membership and queries | Local | Local on each node |
| Room delivery | `send_to_room` | `send_to_cluster_room` for all nodes |
| Heartbeats, queues and rate limits | Per session | Per session on its owner node |
| Leases and recovery checks | Unneeded | Redis with the managed runtime |
| Business ACKs and offline storage | Application | Application |

## Installation

For the current source, place your application beside the `rust-wing` checkout. Add the dependencies you need to the application's `Cargo.toml`. Paths are relative to that manifest. The core example below uses only the first two entries.

```toml
[dependencies]
rust-wing-core = { path = "../rust-wing/rust-wing-core" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

rust-wing-axum = { path = "../rust-wing/rust-wing-axum" }
axum = { version = "0.8", features = ["ws"] }
async-trait = "0.1"

rust-wing-adapter = { path = "../rust-wing/rust-wing-adapter", features = ["redis"] }
```

Keep all three libraries on the same revision. Check the registry for a published version containing the required APIs before replacing paths with version requirements.

### Core example

Save this as `src/main.rs` in your application. It uses an in-memory session to verify that the queued text matches the sent frame.

```rust
use rust_wing_core::{OutboundFrame, RustWing, RustWingConfig};

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let mut alice = wing.accept_client("alice", "browser").await?;
    let frame = OutboundFrame::text("hello");
    let report = wing.send_to_user("alice", frame.clone()).await?;
    assert_eq!(report.local_sessions, 1);
    assert_eq!(alice.outbound.recv().await, Some(frame));
    wing.shutdown().await?;
    Ok(())
}
```

## Examples

Run these commands from the repository root. Follow the linked setup instructions for credentials and external services.

| Example | Command | What to look for |
| --- | --- | --- |
| [Axum](./rust-wing-example/src/main.rs) | `cargo run --locked -p rust-wing-example` | Echo and push on port 3000 |
| [Authentication](./docs/authentication.md) | `cargo run --locked -p rust-wing-example --example authenticated` | Configure the reference credentials and Origin, then compare user and internal routes on port 3001 |
| [Rooms](./rust-wing-example/examples/rooms.rs) | `cargo run --locked -p rust-wing-example --example rooms` | Inspect deduplication and sender exclusion in memory |
| [Cluster rooms](./rust-wing-example/examples/cluster_rooms.rs) | `cargo run --locked -p rust-wing-example --features redis --example cluster_rooms` | Set `RUST_WING_REDIS_URL` to a test Redis for two-node delivery |
| [ACKs](./rust-wing-example/examples/reliable_delivery.rs) | `cargo run --locked -p rust-wing-example --example reliable_delivery` | Simulate lost ACKs and device retries in memory |
| [Warp](./docs/warp.md) | `cargo run --locked -p rust-wing-example --features warp --example warp_gateway` | Configure the two demo credentials, then connect on port 3002 |
| [Capacity](./docs/performance.md) | `cargo build --release --locked -p rust-wing-axum --example capacity` | Build the tool, then follow the two-terminal guide for echo, broadcast or idle runs |

## Connection systems

An authenticated `Identity` contains a `ConnectionType`, `UserId` and optional `ClientId`. Every accepted connection receives its own `SessionId`. Alice can be online in `default` and `admin` at the same time. The application must authorize each identity and connection type.

| `ConnectionPolicy` | Within a single connection type |
| --- | --- |
| `UniqueUser` | A new login replaces the user's previous sessions. |
| `UniqueClient` | **Library default.** Replaces the same user and client slot. Missing client IDs share one unnamed slot. |
| `MultiSession` | Allows multiple sessions even for the same client, as in the local gateway demo. |

Set the fallback with `with_default_connection_policy` and override it with `with_connection_policy("admin", ConnectionPolicy::UniqueUser)`. Subscribe to `subscribe_session_events()` for `Connected` and `Disconnected` events. A slow receiver can miss events on this bounded channel.

## Message delivery

Use `OutboundFrame::text` or `OutboundFrame::binary` for application payloads. For structured JSON, use `WsMessage::event` and `to_text_frame()`. Methods ending in `_in` take the connection type first.

| Target | Methods | Scope |
| --- | --- | --- |
| User | `send_to_user`, `send_to_user_in` | All matching sessions |
| Client | `send_to_client`, `send_to_client_in` | One client slot, including the unnamed slot |
| Session | `send_to_session` | An exact local or remote session |
| Broadcast | `broadcast`, `broadcast_in`, `broadcast_all` | Default, selected or all connection types |
| Local groups | `send_to_local_users_in`, `send_to_local_sessions_in`, `broadcast_local` | Current node only |
| Disconnect | `disconnect_user`, `disconnect_client`, `disconnect_session` | Remove the matching sessions and their routes |

### Rooms and group delivery

A room belongs to one connection type. Each device joins separately. If Alice’s phone joins `team`, her laptop will only receive room messages if it also joins. In the core example, insert this block before `wing.shutdown()`.

```rust
let mut bob = wing.accept_user("bob").await?;
wing.join_room(&alice.session, "team")?;
wing.join_room(&bob.session, "team")?;
wing.join_room(&bob.session, "release")?;

let report = wing
    .send_to_rooms_except(
        ["team", "release"],
        alice.session.id(),
        OutboundFrame::text("Ready"),
    )
    .await?;
assert_eq!(report.local_sessions, 1);
assert_eq!(bob.outbound.recv().await, Some(OutboundFrame::text("Ready")));
```

Bob gets one copy even though he belongs to both rooms. `send_to_room` and `send_to_rooms_except` stay local. For distributed delivery use `send_to_cluster_room` or `send_to_cluster_rooms_except`. Closing a session clears its memberships. Authorize and join again after reconnecting. See [rooms](./docs/rooms.md).

## Axum and Warp

Use the [Axum router example](./docs/runtime-reference.md#axum-websocket-routes) to mount `/ws` in an existing service.

- **Axum 0.8.** Use `upgrade_with_auth` and implement `AxumAuthenticator` to verify credentials before upgrading. Use `upgrade_with_auth_policy` to restrict origins and configure a deadline. If authentication already ran, pass a trusted `Identity` to `upgrade_with_handler`.
- **Application messages.** Implement `AxumMessageHandler::handle_text` and `handle_binary` as needed. See the [Axum handler](./rust-wing-example/src/main.rs) and [authenticated routes](./rust-wing-example/examples/authenticated.rs). Axum checks readiness before upgrade and again during admission. An unready gateway returns HTTP 503 or Close 1013 if already upgraded.
- **Warp 0.4.** The [optional gateway example](./rust-wing-example/examples/warp_gateway/main.rs) uses the core directly. For another framework, drain `AcceptedSession.outbound` into the socket and use `spawn_session_transport` to manage cleanup.

### Heartbeat protocol

Axum and the Warp example share `try_handle_heartbeat_text`. From the connected browser console, try a v1 heartbeat.

```js
socket.send(JSON.stringify({
  type: "heartbeat",
  event: "client_report",
  request_id: "ping-1",
  data: { client_time: Date.now() }
}));
```

The `heartbeat_ack` echoes the request ID and reports client time, server time and heartbeat settings. Omitting `version` selects v1. Unsupported heartbeat versions are rejected before refreshing activity. Applications control business message versions. Background maintenance also probes idle sockets with WebSocket Ping.

## HTTP API

Mount the management router on a trusted network. Pass a nonempty key from your application configuration. Its guard protects the entire router, including metrics and probes. Authorize user-facing requests separately.

```rust
use rust_wing_axum::{ApiKeySendApiGuard, send_api_router};
use rust_wing_core::RustWing;

pub fn internal_routes(wing: RustWing, key: String) -> axum::Router {
    send_api_router(wing, ApiKeySendApiGuard::new(key))
}
```

| Method | Routes |
| --- | --- |
| POST | `/send/user`, `/send/client`, `/send/session`, `/broadcast`, `/broadcast/all` |
| POST | `/disconnect/user`, `/disconnect/client`, `/disconnect/session` |
| GET | `/stats`, `/stats/local`, `/metrics`, `/health/live`, `/health/ready` |
| GET | `/cluster/nodes`, `/cluster/routes`, `/systems/{connection_type}/routes` |

The `/systems/{connection_type}` prefix also works with user and client sends, user and client disconnects and `/broadcast`. A path value overrides the request body. See the [runtime reference](./docs/runtime-reference.md) for all endpoints and failure responses.

### Delivery reports and retries

```json
{"delivered":3,"local_sessions":2,"remote_nodes":1,"remote_failures":0}
```

**This means two local enqueues and one successful node publish.** The number of clients that received or processed the message is still unknown. Check `remote_failures` even on HTTP 200. If discovery fails after a local enqueue, `PartialDelivery` carries progress in `report`. Retrying the entire request can duplicate deliveries.

Generate a `MessageId` once per logical message and reuse it on retries. The [ACK example](./docs/reliable-delivery.md) keeps per-device state in memory. Applications own persistent storage, replay and deduplication.

## Cluster routing

`PresenceStore` locates sessions. `NodePublisher` forwards a `ClusterEnvelope` to each destination node. A subscriber delivers it locally. For room sends, a candidate node may have no matching members. Keep external `ExternalMessage` traffic on separate subjects or topics.

| Deployment | Adapter features | Presence | Node transport |
| --- | --- | --- | --- |
| Standalone | Core only | Local registry | None |
| Redis | `redis` | Redis | Redis Pub/Sub |
| Redis + NATS | `redis,nats` | Redis | NATS |
| Redis + Kafka | `redis,kafka` | Redis | Kafka |
| Custom | As needed | `PresenceStore` | `NodePublisher` and matching subscriber |

- Use `DistributedRustWing::connect` to start a managed cluster. Choose **one** node transport. The `nats` or `kafka` feature alone also supports external consumers. Kafka backend calls on Windows return `BackendUnavailable`.
- Redis supports standalone, Cluster and Sentinel. The v3 routing keys share one hash slot. Stop all v2 nodes before switching. Redis Pub/Sub cannot replay messages missed during a disconnect.
- Use a distinct node ID per instance. Losing a lease or managed subscription blocks new sessions. After recovery, route ownership is checked again. Upgrade all receivers before enabling room sends and use `handle_cluster_envelope_async` for custom subscribers.

See [managed and custom adapters](./docs/runtime-reference.md#cluster-routing) and [recovery limits](./docs/cluster-recovery.md).

## Configuration

Use `RustWing::from_config` for checked standalone startup. For clusters use an adapter runtime or inject the dependencies through `with_cluster_checked`. Setting `cluster.enabled` alone cannot provide a backend.

| `RustWingConfig` field | Default | Meaning |
| --- | --- | --- |
| `node_id` | `node-<UUID v7>` | `from_env()` reads `RUST_WING_NODE_ID` |
| `default_connection_policy` / `connection_policies` | `UniqueClient` / `{}` | Fallback and per-type overrides |
| `heartbeat_interval` / `heartbeat_timeout` | 30 s / 90 s | Client heartbeat interval and inactivity window |
| `write_queue_capacity` / `session_event_capacity` | 64 / 256 | Frames per session and lifecycle events per manager |
| `maintenance.enabled` / `maintenance.interval` | `true` / 15 s | Background scans |
| `maintenance.probe_timeout` | 10 s | Wait after a Ping |
| `maintenance.max_probe_per_tick` / `maintenance.max_cleanup_per_tick` | 4,096 / 1,024 | Probe and removal limits per scan |
| `cluster.enabled` | `false` | Distributed routing |
| `cluster.route_ttl` / `cluster.node_lease_ttl` | 90 s / 30 s | Session route and node lease lifetimes |

### Resource limits and backpressure

| `RustWingConfig.limits` | Default | Scope |
| --- | --- | --- |
| `max_connections` / `max_concurrent_admissions` | 10,000 / 128 | Session slots and concurrent admission operations per manager |
| `max_message_bytes` / `max_queue_bytes` | 64 KiB / 4 MiB | Single payload and per-session queue budget |
| `inbound_messages_per_second` / `inbound_bytes_per_second` | 120 / 1 MiB | Per-session token capacities and refill rates |

The effective queue length is `min(write_queue_capacity, max_queue_bytes / max_message_bytes)`. `Session::enqueue` returns `QueueFull` immediately on saturation. The manager cleans up slow consumers during delivery. The connection limit is an admission setting. Size each deployment using its actual workload.

## Observability and deployment

- Use `/health/ready` to route new connections. `/health/live` checks whether HTTP still responds. Supply the configured guard credentials to probes and scrapers.
- `/stats/local` and `/metrics` read local counters and cached health. `/stats` can query cluster backends. The application selects a `tracing` subscriber. See [metrics and alerts](./docs/observability.md).
- Call `start_draining()` to reject new connections while existing sessions stay active. Wait for load balancers to remove the node, then call `shutdown().await` on the owning runtime so its subscriber also stops. Draining is irreversible. See [rolling updates](./docs/deployment.md) and [Nginx WSS](./docs/nginx-wss.conf).

## Performance

The [phase 1 report](./docs/performance.md) covers 36 Windows 11 loopback runs with Rust 1.94.0 on 2026-12-19, based on `d2f691b` plus local fixes. The server and load generator shared one host. The runs opened 144,900 connections in total. At 10,000 concurrent connections, the median of three runs per scenario was as follows.

| Echo P99 | Broadcast P99 | Server RSS after 3 s idle |
| ---: | ---: | ---: |
| 253.19 ms | 293.24 ms | 1,387.7 MiB |

The idle run was shorter than a heartbeat interval. These [historical measurements](./docs/capacity-baseline.csv) do not establish current production or cluster capacity. Long-running and 100,000-connection scenarios remain unverified.

## Documentation

| Topic | Guides |
| --- | --- |
| Design | [Architecture](./docs/source-architecture.md) · [Runtime reference](./docs/runtime-reference.md) |
| Integration | [Authentication](./docs/authentication.md) · [Warp](./docs/warp.md) · [Rooms](./docs/rooms.md) · [ACKs](./docs/reliable-delivery.md) |
| Operations | [Deployment](./docs/deployment.md) · [Recovery](./docs/cluster-recovery.md) · [Observability](./docs/observability.md) · [Performance](./docs/performance.md) |
| Development | [Testing](./docs/testing.md#english) · [Roadmap](./ROADMAP.md) · [Changelog](./CHANGELOG.md) · [Release guide](./docs/release.md) |

## Development and contributing

Keep changes focused and include tests for behavior changes. From the repository root, run the following checks before opening a pull request.

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo test --workspace --locked
```

[CI](./.github/workflows/ci.yml) targets Linux and Windows. Follow the [testing guide](./docs/testing.md#english) for feature combinations and dedicated Redis, NATS and Kafka environments. Only run outage scenarios on disposable services.

## License

[LICENSE](./LICENSE) contains the Apache 2.0 text. The [workspace manifest](./Cargo.toml) declares `MIT OR Apache-2.0`. The maintainers still need to reconcile the license files and metadata before release.
