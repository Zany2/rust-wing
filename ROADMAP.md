# RustWing Roadmap

English | [简体中文](./ROADMAP_zh.md) · [Back to README](./README.md)

**RustWing is at `0.0.1`. Phase 6 prepares the libraries for a stable release.**
The versions below suggest an order
of work. Scope may change with test results and user feedback. No release dates are set.

## Project scope

RustWing manages WebSocket connections, sessions, and message routing. Applications can
use the core library on its own and add Axum or distributed adapters as needed.
See the [source architecture](./docs/source-architecture.md) for crate responsibilities.

Applications own accounts, authentication, authorization, and data persistence. They
define domain models such as chat history and contact lists. Even in a cluster, a successful
local enqueue or remote publication does not establish that a client received the message.

## Current progress

Checked items have implementations in this repository. Unchecked items in the phases below
describe work that remains.

- [x] Isolate sessions by connection type and support unique-user, unique-client, and multi-session policies.
- [x] Target users, clients, or sessions and broadcast within one connection type or across all types.
- [x] Manage local rooms by session, deduplicate room unions, exclude a session, and send to temporary batches.
- [x] Provide heartbeat probes, inactive session cleanup, bounded write queues, backpressure, and resource limits.
- [x] Support Axum [authentication](./docs/authentication.md), application message handlers, and HTTP send endpoints.
- [x] Store presence in Redis and select Redis, NATS, or Kafka (non-Windows only) for node transport.
- [x] Provide [metrics and tracing](./docs/observability.md), readiness checks, [draining and graceful shutdown](./docs/deployment.md).
- [x] Provide single-node capacity tooling and run WebSocket and external service integration tests in [CI](./.github/workflows/ci.yml).

## Phase 1 · 0.1.x · Core stability and capacity testing

- [x] Review public APIs, configuration defaults, and error semantics. See the [review and partial delivery example](./docs/core-api-review.md) (in Chinese).
- [x] Fix the admission race, remote close and replacement validation, stale manual reaping decisions, and time overflows. Add [regression tests](./rust-wing-core/tests/core.rs).
- [x] Align route lifetimes with liveness probes and verify that idle sessions stay connected when they respond promptly to the first Ping.
- [x] Measure echo, broadcast, and idle workloads from 100 to 10,000 connections on Windows loopback. Publish the [procedure](./docs/performance.md) and [36 individual results](./docs/capacity-baseline.csv).
- [x] Verify session, queue, and route cleanup in [core tests](./rust-wing-core/tests/load.rs) for slow consumers, reconnect storms, and five minutes of sustained delivery.
- [ ] Run a separate 100,000-connection experiment if the load generator and system resources permit. Record actual connections, latency, memory use, and bottlenecks.
- [ ] Track memory over a long-running WebSocket workload and verify resource release after disconnects.

The 10,000 and 100,000 figures are experiment sizes. Deployment capacity depends on the
test environment, message workload, and latency requirements.

## Phase 2 · 0.2.x · Rooms and group delivery

- [x] Define [per-session membership, disconnect cleanup, and isolation across connection types](./docs/rooms.md).
- [x] Implement local membership queries, single-room delivery, deduplicated room unions, and session exclusion.
- [x] Show how channels and exact topics share room membership and how temporary batches reuse local delivery in the [example](./rust-wing-example/examples/rooms.rs).
- [ ] Verify multiple devices, repeated joins, isolation, batch deduplication, concurrent leaves, and disconnect cleanup.

## Phase 3 · 0.3.x · Cluster routing and failure recovery

- [x] Add [cross-node room delivery](./docs/rooms.md) with session deduplication, exclusions and a [two-node example](./rust-wing-example/examples/cluster_rooms.rs).
- [x] Add [Redis subscriber probes, Sentinel master discovery and route ownership checks after recovery](./docs/cluster-recovery.md).
- [x] Extend the [subscriber recovery tests](./rust-wing-adapter/tests/broker_lifecycle.rs) with Redis failover and network interruption scenarios.
- [ ] Verify node leases, stale route cleanup, and cross-node session replacement after recovery. Record recovery times and delivery failures.
- [ ] Run the cross-node room scenarios for membership changes, migration and node shutdown.

## Phase 4 · 0.4.x · Delivery reliability evaluation

- [x] Document [local enqueue, node publication, client receipt and application processing](./docs/reliable-delivery.md) and define application responsibilities.
- [x] Provide `MessageId` and a [partial delivery and reconnect example](./rust-wing-example/examples/reliable_delivery.rs) with staged acknowledgements, bounded per-device retries and deduplication.
- [ ] Run the example and focused checks for ACK loss, device isolation, duplicates and timeouts.

## Phase 5 · 0.5.x · Framework integrations and examples

- [x] Integrate [Warp 0.4](./docs/warp.md) directly with core sessions, routing and managed transports. Share heartbeat handling with Axum.
- [x] Provide a [complete example](./rust-wing-example/examples/warp_gateway/main.rs) with HTTP routes, WebSocket authentication, targeted push, draining and graceful shutdown.
- [ ] Run the [Warp scenarios](./rust-wing-example/examples/warp_gateway/tests.rs) and Axum regression tests for upgrade, replacement, heartbeat, delivery and shutdown.

## Phase 6 · 1.0.0 · Stable release preparation (current)

- [x] Document the [proposed API and protocol compatibility policy](./docs/release.md), deprecation, upgrades and rollback.
- [x] Record platform and adapter combinations, [capacity measurements](./docs/performance.md), [recovery limits](./docs/cluster-recovery.md) and [deployment guidance](./docs/deployment.md).
- [x] Add [wire compatibility fixtures](./rust-wing-core/tests/compatibility.rs), crate documentation and [CI package checks](./.github/workflows/ci.yml).
- [ ] Verify the release candidate, resolve licensing and complete the release checklist before publishing.

## Under consideration

These ideas have no assigned release. Phase 4 will help determine which messaging features
would work well as optional extensions.

- Framework-managed application ACKs, persistent offline delivery and session recovery.
- Client SDKs for other languages and a web-based administration console.
