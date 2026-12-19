<p align="center">
  <img src="./docs/images/logo.png" alt="RustWing" width="120"/>
</p>

<h1 align="center">RustWing</h1>

<p align="center">
  面向 Rust 的 WebSocket 会话管理与分布式路由框架。
</p>

<p align="center">
  <img alt="Rust" src="https://img.shields.io/badge/Rust-2024-000000?logo=rust&logoColor=white" />
  <img alt="Status" src="https://img.shields.io/badge/status-pre--1.0-orange" />
  <img alt="License" src="https://img.shields.io/badge/license-see%20LICENSE-blue" />
</p>

<p align="center">
  <a href="./README.md">English</a> | 简体中文
</p>

---

RustWing 管理 WebSocket 会话，按用户、设备、房间和服务节点路由消息。可将核心库嵌入 Tokio 应用，也可用 Axum 搭建独立网关，让其他业务服务通过 HTTP 或消息组件推送。

**工作区版本 `0.0.1` · 稳定版发布准备中。** 公共 API 仍可能调整。[路线图](./ROADMAP_zh.md)列出了待验证事项。升级前请查看[未发布变更](./CHANGELOG.md)和[升级指南](./docs/release.md)。

[快速开始](#快速开始) · [安装](#安装) · [示例](#示例) · [消息投递](#消息投递) · [集群路由](#集群路由) · [文档导航](#文档导航)

## 功能特性

- 按**连接体系**隔离用户，独立配置多端登录策略，订阅连接与断开事件。
- 按**用户、设备或会话**定向发送，支持多房间合并去重、排除发送端和跨体系广播。
- 通过**有界队列和入站限流**控制资源消耗，探测空闲连接并清理慢消费者。
- 使用 **Redis** 保存路由和节点租约，节点间消息可通过 Redis Pub/Sub、NATS 或 Kafka 传输。
- 通过**就绪探测、Prometheus 指标和 `tracing` 事件**观察运行状态，支持摘流与优雅停机。

例如，通知服务可向 Alice 的全部设备推送，聊天室可排除她正在发言的会话，游戏服务可独立设置登录策略。用户认证、操作授权和业务数据持久化由应用负责。

## 快速开始

**1. 启动本地 Axum 示例。** 使用支持 Edition 2024 的 stable Rust，在仓库根目录运行以下命令。默认构建无需外部服务。

```sh
cargo run --locked -p rust-wing-example
```

**2. 在浏览器打开[本地网关](http://127.0.0.1:3000/)。** 在该页面的开发者控制台中，以 Alice 的身份建立连接并发送文本。

```js
const socket = new WebSocket("ws://127.0.0.1:3000/ws?user=alice&client=browser");
socket.onmessage = ({ data }) => console.log(data);
socket.onopen = () => socket.send("hello");
```

**3. 等待收到 `echo` 事件**，确认 `data.text` 为 `hello`。在同一控制台查看会话，再通过 HTTP 推送一条消息。

```js
console.log(await (await fetch("/sessions/alice")).json());
const response = await fetch("/send/user", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ user_id: "alice", message: "Order shipped" })
});
console.log(response.status, await response.text());
```

当 Alice 只有一条连接时，预期 HTTP 返回 200 和 `local_sessions: 1`，WebSocket 另收到文本 `Order shipped`。结束时执行 `socket.close()`，再在服务终端按 Ctrl+C。

> **仅限本地演示。** 示例信任 `user` 参数或 `x-user-id` 请求头，采用 `MultiSession`。未配置密钥时管理接口开放。若已配置非空的 `RUST_WING_SEND_API_KEY`，请改用可信 HTTP 客户端携带匹配的 `x-api-key` 发起 POST 请求。不要将管理密钥写入浏览器代码。部署前请阅读[认证指南](./docs/authentication.md)。

## 整体架构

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

每个节点只持有自己的网络连接。`RustWing` 的克隆共享会话索引、房间和运行状态。核心库定义集群契约，启用集群时由适配器提供具体实现。

| Crate | 职责 |
| --- | --- |
| [rust-wing-core](./rust-wing-core/README.md) | 会话、路由、房间、协议、后台维护和集群契约 |
| [rust-wing-axum](./rust-wing-axum/README.md) | Axum 0.8 升级、鉴权扩展、消息处理和 HTTP 路由 |
| [rust-wing-adapter](./rust-wing-adapter/README.md) | 内存适配器、Redis、NATS、Kafka 和托管分布式运行时 |
| [rust-wing-example](./rust-wing-example/src/main.rs) | 可运行示例，包含 Warp 0.4 接入，不单独发布 |

### 功能支持矩阵

| 能力 | 单机 | 集群 |
| --- | --- | --- |
| 登录策略、用户、客户端和会话投递 | 本地索引 | 本地索引与共享路由 |
| 房间成员与查询 | 本地 | 各节点独立维护 |
| 房间发送 | `send_to_room` | 跨节点使用 `send_to_cluster_room` |
| 心跳、队列与限流 | 按会话 | 由会话所属节点执行 |
| 租约与恢复核对 | 无需配置 | 托管运行时使用 Redis |
| 业务确认与离线存储 | 应用负责 | 应用负责 |

## 安装

使用当前源码时，将应用目录与 `rust-wing` 仓库目录并列。在应用的 `Cargo.toml` 中按需添加依赖，路径相对于该清单。下方核心示例只需前两项。

```toml
[dependencies]
rust-wing-core = { path = "../rust-wing/rust-wing-core" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

rust-wing-axum = { path = "../rust-wing/rust-wing-axum" }
axum = { version = "0.8", features = ["ws"] }
async-trait = "0.1"

rust-wing-adapter = { path = "../rust-wing/rust-wing-adapter", features = ["redis"] }
```

三个库应使用同一源码版本。切换为注册表版本依赖前，请确认所需版本已发布且包含目标 API。

### 核心库示例

将以下内容保存为应用的 `src/main.rs`。示例使用内存会话，确认取出的消息帧与发送的内容一致。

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

## 示例

在仓库根目录运行下列命令。需要凭据或外部服务时请先按链接完成配置。

| 示例 | 命令 | 预期结果与前置条件 |
| --- | --- | --- |
| [Axum](./rust-wing-example/src/main.rs) | `cargo run --locked -p rust-wing-example` | 在 3000 端口观察回显与推送 |
| [身份认证](./docs/authentication.md) | `cargo run --locked -p rust-wing-example --example authenticated` | 配置示例凭据与 Origin 后，在 3001 端口对比用户与内部路由 |
| [本地房间](./rust-wing-example/examples/rooms.rs) | `cargo run --locked -p rust-wing-example --example rooms` | 在内存中观察多房间去重与排除发送端 |
| [集群房间](./rust-wing-example/examples/cluster_rooms.rs) | `cargo run --locked -p rust-wing-example --features redis --example cluster_rooms` | 设置 `RUST_WING_REDIS_URL` 指向测试 Redis，观察双节点投递 |
| [可靠消息](./rust-wing-example/examples/reliable_delivery.rs) | `cargo run --locked -p rust-wing-example --example reliable_delivery` | 在内存中模拟确认丢失和按设备补发 |
| [Warp](./docs/warp.md) | `cargo run --locked -p rust-wing-example --features warp --example warp_gateway` | 配置两项演示凭据后连接 3002 端口 |
| [容量测量](./docs/performance.md) | `cargo build --release --locked -p rust-wing-axum --example capacity` | 构建工具，按指南在两个终端分别启动服务端与负载端，测量回显、广播或空闲场景 |

## 连接体系

通过认证的 `Identity` 包含连接体系 `ConnectionType`、用户 `UserId` 和可选客户端 `ClientId`。每条连接都会获得独立的 `SessionId`。Alice 可同时登录 `default` 与 `admin`，应用需要分别校验身份和体系访问权限。

| `ConnectionPolicy` | 同一连接体系内的行为 |
| --- | --- |
| `UniqueUser` | 新登录替换该用户的旧会话。 |
| `UniqueClient` | **库默认值。** 同用户同客户端相互替换。未指定客户端时共用一个未命名槽位。 |
| `MultiSession` | 同一客户端也可保留多条会话，本地网关示例采用此策略。 |

通过 `with_default_connection_policy` 设置默认策略，用 `with_connection_policy("admin", ConnectionPolicy::UniqueUser)` 单独覆盖管理员体系。调用 `subscribe_session_events()` 订阅 `Connected` 与 `Disconnected` 事件。通道有界，消费过慢可能漏掉事件。

## 消息投递

业务负载可使用 `OutboundFrame::text` 或 `OutboundFrame::binary`。结构化 JSON 可通过 `WsMessage::event` 和 `to_text_frame()` 构建。以 `_in` 结尾的方法将连接体系作为第一个参数。

| 目标 | 方法 | 范围 |
| --- | --- | --- |
| 用户 | `send_to_user`、`send_to_user_in` | 体系内该用户的所有匹配会话 |
| 客户端 | `send_to_client`、`send_to_client_in` | 指定客户端槽位，可选择未命名槽位 |
| 会话 | `send_to_session` | 精确的本地或远端会话 |
| 广播 | `broadcast`、`broadcast_in`、`broadcast_all` | 默认体系、指定体系或全部体系 |
| 本地分组 | `send_to_local_users_in`、`send_to_local_sessions_in`、`broadcast_local` | 仅当前节点 |
| 主动断开 | `disconnect_user`、`disconnect_client`、`disconnect_session` | 注销匹配会话并清理路由 |

### 房间与分组投递

房间按连接体系隔离，每台设备单独加入。Alice 的手机加入 `team` 后，电脑仍需单独入房才能接收房间消息。可将下段代码插入核心示例的 `wing.shutdown()` 之前。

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

Bob 同时属于两个房间，只收到一份消息。`send_to_room` 和 `send_to_rooms_except` 始终只投递到本地。跨节点使用 `send_to_cluster_room` 或 `send_to_cluster_rooms_except`。会话关闭会清理成员关系，重连后须重新授权并入房。详见[房间指南](./docs/rooms.md)。

## Axum 与 Warp

已有 Axum 服务可参考[路由示例](./docs/runtime-reference_zh.md#axum-websocket-路由)挂载 `/ws`。

- 在 **Axum 0.8** 中使用 `upgrade_with_auth` 和 `AxumAuthenticator` 在升级前验证凭据。通过 `upgrade_with_auth_policy` 限制 Origin 和设置超时。若已在上游完成认证，可向 `upgrade_with_handler` 传入可信的 `Identity`。
- 处理**业务消息**时，按需实现 `AxumMessageHandler::handle_text` 和 `handle_binary`。参考 [Axum 处理器](./rust-wing-example/src/main.rs)和[鉴权路由](./rust-wing-example/examples/authenticated.rs)。Axum 在升级前和会话接入时检查就绪状态，未就绪时返回 HTTP 503，若已升级则使用 Close 1013。
- **Warp 0.4** 的[可选网关示例](./rust-wing-example/examples/warp_gateway/main.rs)直接接入核心库。自行集成其他框架时，需将 `AcceptedSession.outbound` 中的帧写入网络连接，可用 `spawn_session_transport` 托管清理。

### 心跳协议

Axum 和 Warp 示例共用 `try_handle_heartbeat_text`。可在浏览器连接仍打开时发送 v1 心跳。

```js
socket.send(JSON.stringify({
  type: "heartbeat",
  event: "client_report",
  request_id: "ping-1",
  data: { client_time: Date.now() }
}));
```

返回的 `heartbeat_ack` 回显请求标识，并携带客户端时间、服务端时间和心跳配置。省略 `version` 时默认使用 v1。不支持的心跳版本会在刷新活跃时间前被拒绝。业务消息版本由应用决定。后台维护还会对空闲连接发送 WebSocket Ping。

## HTTP 接口

将管理路由挂载在受信网络中，从应用配置传入非空密钥。保护器覆盖整组路由，包括指标和探测接口。用户侧请求应单独校验目标访问权限。

```rust
use rust_wing_axum::{ApiKeySendApiGuard, send_api_router};
use rust_wing_core::RustWing;

pub fn internal_routes(wing: RustWing, key: String) -> axum::Router {
    send_api_router(wing, ApiKeySendApiGuard::new(key))
}
```

| 方法 | 路径 |
| --- | --- |
| POST | `/send/user`, `/send/client`, `/send/session`, `/broadcast`, `/broadcast/all` |
| POST | `/disconnect/user`, `/disconnect/client`, `/disconnect/session` |
| GET | `/stats`, `/stats/local`, `/metrics`, `/health/live`, `/health/ready` |
| GET | `/cluster/nodes`, `/cluster/routes`, `/systems/{connection_type}/routes` |

用户与客户端的发送、断开接口以及 `/broadcast` 还可使用 `/systems/{connection_type}` 前缀。路径中的体系优先于请求体。完整接口和异常响应见[运行时参考](./docs/runtime-reference_zh.md)。

### 投递报告与重试

```json
{"delivered":3,"local_sessions":2,"remote_nodes":1,"remote_failures":0}
```

**这表示两个本地会话入队成功，并成功发布到一个远端节点。** 实际收到或处理消息的客户端数量仍未知。即使 HTTP 返回 200，也要检查 `remote_failures`。本地已入队但远端查询失败时，`PartialDelivery` 会通过 `report` 保留进度，整批重发可能造成重复投递。

每条业务消息只生成一次 `MessageId`，重试时复用。[ACK 示例](./docs/reliable-delivery.md)在内存中按设备记录状态。消息持久化、补发和去重由应用实现。

## 集群路由

`PresenceStore` 定位会话，`NodePublisher` 将 `ClusterEnvelope` 转发到各目标节点，订阅器再执行本地投递。房间投递的候选节点可能没有匹配成员。外部业务消息 `ExternalMessage` 应使用独立的 Subject 或 Topic。

| 部署方案 | 适配器特性 | 在线路由 | 节点传输 |
| --- | --- | --- | --- |
| 单机 | 只需核心库 | 本地索引 | 无 |
| Redis | `redis` | Redis | Redis Pub/Sub |
| Redis + NATS | `redis,nats` | Redis | NATS |
| Redis + Kafka | `redis,kafka` | Redis | Kafka |
| 自定义 | 按需 | `PresenceStore` | `NodePublisher` 与配套订阅器 |

- 通过 `DistributedRustWing::connect` 启动托管集群，每个运行时选择**一种**节点传输。单独启用 `nats` 或 `kafka` 也可接入外部消息消费者。Windows 上 Kafka 后端操作返回 `BackendUnavailable`。
- Redis 支持单节点、Cluster 与 Sentinel。v3 路由键共用一个哈希槽，切换前需先停止所有 v2 节点。Redis Pub/Sub 无法自动补发断线期间的消息。
- 为各实例分配独立的节点标识。租约失效或托管订阅中断时暂停新接入，恢复后重新核对路由归属。启用跨节点房间发送前先升级所有接收者，自管订阅请使用 `handle_cluster_envelope_async`。

详见[托管与自定义适配器](./docs/runtime-reference_zh.md#集群路由)和[故障恢复限制](./docs/cluster-recovery.md)。

## 配置项

单机使用 `RustWing::from_config` 校验配置并启动。集群使用适配器托管运行时，或通过 `with_cluster_checked` 注入依赖。单独开启 `cluster.enabled` 无法创建后端。

| `RustWingConfig` 字段 | 默认值 | 含义 |
| --- | --- | --- |
| `node_id` | `node-<UUID v7>` | `from_env()` 可读取 `RUST_WING_NODE_ID` |
| `default_connection_policy` / `connection_policies` | `UniqueClient` / `{}` | 默认策略及各体系的覆盖策略 |
| `heartbeat_interval` / `heartbeat_timeout` | 30 s / 90 s | 客户端心跳间隔与失活窗口 |
| `write_queue_capacity` / `session_event_capacity` | 64 / 256 | 每会话出站帧数与每管理器生命周期事件容量 |
| `maintenance.enabled` / `maintenance.interval` | `true` / 15 s | 后台扫描开关和间隔 |
| `maintenance.probe_timeout` | 10 s | Ping 探测后的等待时间 |
| `maintenance.max_probe_per_tick` / `maintenance.max_cleanup_per_tick` | 4,096 / 1,024 | 每轮探测和清理上限 |
| `cluster.enabled` | `false` | 分布式路由开关 |
| `cluster.route_ttl` / `cluster.node_lease_ttl` | 90 s / 30 s | 会话路由与节点租约有效期 |

### 资源限制与背压

| `RustWingConfig.limits` | 默认值 | 范围 |
| --- | --- | --- |
| `max_connections` / `max_concurrent_admissions` | 10,000 / 128 | 每管理器的会话槽位和并发接入操作 |
| `max_message_bytes` / `max_queue_bytes` | 64 KiB / 4 MiB | 单条消息与每会话队列负载预算 |
| `inbound_messages_per_second` / `inbound_bytes_per_second` | 120 / 1 MiB | 每会话的消息与字节令牌容量和每秒补充量 |

实际队列长度为 `min(write_queue_capacity, max_queue_bytes / max_message_bytes)`。队列满时 `Session::enqueue` 立即返回 `QueueFull`，管理器投递路径会清理慢消费者。连接上限控制接入，实际部署容量仍需结合业务负载测量。

## 可观测性与部署

- 使用 `/health/ready` 判断能否接收新连接，`/health/live` 检查 HTTP 是否仍可响应。按保护器要求为探测器和采集器配置凭据。
- `/stats/local` 和 `/metrics` 读取本地计数与缓存健康状态，`/stats` 可能查询集群后端。应用自行配置 `tracing` 订阅器。详见[指标与告警](./docs/observability.md)。
- 调用 `start_draining()` 停止新接入，已有会话继续收发。等待负载均衡摘流后，对持有订阅器的运行时调用 `shutdown().await`，确保订阅也退出。摘流不可逆。详见[滚动更新](./docs/deployment.md)和 [Nginx WSS 配置](./docs/nginx-wss.conf)。

## 性能与容量

[第一阶段报告](./docs/performance.md)记录了 2026-12-19 在 Windows 11、Rust 1.94.0 下完成的 36 次本机回环实验，源码基于 `d2f691b` 及当时的本地修复。服务端与负载端共用一台机器，累计建立 144,900 次连接。下表为 10,000 并发连接档各场景 3 次结果的中位数。

| 回显 P99 | 广播 P99 | 空闲 3 秒结束时服务端 RSS |
| ---: | ---: | ---: |
| 253.19 ms | 293.24 ms | 1,387.7 MiB |

空闲测量未覆盖一个默认心跳周期。这些[历史记录](./docs/capacity-baseline.csv)无法证明当前版本的生产或集群容量。长期真实连接与 10 万并发仍待验证。

## 文档导航

| 主题 | 文档 |
| --- | --- |
| 设计 | [源码架构](./docs/source-architecture.md) · [运行时参考](./docs/runtime-reference_zh.md) |
| 接入 | [认证](./docs/authentication.md) · [Warp](./docs/warp.md) · [房间](./docs/rooms.md) · [可靠消息](./docs/reliable-delivery.md) |
| 运维 | [部署](./docs/deployment.md) · [故障恢复](./docs/cluster-recovery.md) · [可观测性](./docs/observability.md) · [性能](./docs/performance.md) |
| 开发 | [测试指南](./docs/testing.md#简体中文) · [路线图](./ROADMAP_zh.md) · [变更记录](./CHANGELOG.md) · [发布指南](./docs/release.md) |

## 开发与贡献

请保持改动聚焦，为行为变化补充测试。提交拉取请求前，在仓库根目录执行以下检查。

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo test --workspace --locked
```

[CI](./.github/workflows/ci.yml) 面向 Linux 和 Windows。特性组合以及 Redis、NATS、Kafka 专用环境见[测试指南](./docs/testing.md#简体中文)。故障演练仅使用可销毁的独立服务。

## 许可证

[LICENSE](./LICENSE) 包含 Apache 2.0 文本，[工作区清单](./Cargo.toml) 声明 `MIT OR Apache-2.0`。发布前仍需维护者核对许可证文件和元数据。
