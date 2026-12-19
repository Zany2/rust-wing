<p align="center">
  <img src="./docs/images/logo.png" alt="RustWing" width="120"/>
</p>

<h1 align="center">RustWing</h1>

<p align="center">
  面向 Rust 实时服务的模块化 WebSocket 基础框架。
</p>

<p align="center">
  <img alt="Rust" src="https://img.shields.io/badge/Rust-2024-000000?logo=rust&logoColor=white" />
  <img alt="Status" src="https://img.shields.io/badge/status-early--stage-orange" />
  <img alt="License" src="https://img.shields.io/badge/license-see%20LICENSE-blue" />
</p>

<p align="center">
  <a href="./README.md">English</a> | 简体中文
</p>

---

RustWing 是一个处于早期阶段的 Rust WebSocket 框架，用于构建实时服务。
它专注于很多 WebSocket 应用都会重复实现的基础能力：连接生命周期、会话索引、
心跳处理、有界出站队列、按用户投递消息，以及分布式路由。

项目由多个职责清晰的 crate 组成。应用可以只使用核心连接管理器，也可以接入
Axum WebSocket 集成，或在需要多节点投递时接入 Redis 等外部基础设施。

## 功能特性

- 使用强类型表示连接体系、用户、客户端、会话和节点标识。
- 支持多连接体系，并可配置默认策略和体系级策略覆盖。
- 使用有界出站队列，并明确处理背压。
- 支持按用户本地投递和本地广播。
- 内置心跳确认和不活跃会话回收。
- 通过在线状态存储和节点发布器支持可选的集群路由。
- 提供 adapter bridge，便于接入自定义基础设施。
- 提供 Axum WebSocket 升级集成。
- 提供受保护的本地 Prometheus 指标和结构化 `tracing` 事件。
- Redis 在线状态、发布器和订阅器通过 `redis` feature 启用。

## Workspace

| Crate | 作用 |
| --- | --- |
| `rust-wing-core` | 核心会话、协议、路由、心跳和管理器 API。 |
| `rust-wing-axum` | 基于 `rust-wing-core` 的 Axum WebSocket 集成。 |
| `rust-wing-adapter` | 适配器契约、内存适配器和可选的 Redis、NATS、Kafka 后端。 |
| `rust-wing-example` | 可运行的 Axum 应用，以及通过 `warp` 特性启用的 [Warp 示例](./docs/warp.md)。 |

当前 crate 和模块关系图见 [源码架构图](./docs/source-architecture.md)。

## 当前状态

RustWing 目前可以作为基础框架使用，但公共 API 仍处于稳定前阶段。在稳定版本发布前，
crate 边界、配置命名和 adapter 细节仍可能调整。

当前开发重点、后续阶段目标和待讨论的方向见[项目路线图](./ROADMAP_zh.md)。
兼容范围、平台组合与升级步骤见[发布指南](./docs/release.md)，尚未发布的改动见[变更记录](./CHANGELOG.md)。

## 安装

体验当前源码请使用下方路径依赖。注册表依赖示例使用工作区版本号，使用前请确认对应版本已发布并包含所需功能。

```toml
[dependencies]
rust-wing-core = "0.0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

如果使用 Axum 集成：

```toml
rust-wing-axum = "0.0.1"
axum = { version = "0.8", features = ["ws"] }
```

如果使用 Redis 集群 adapter：

```toml
rust-wing-adapter = { version = "0.0.1", features = ["redis"] }
```

在本仓库内开发时，可以直接引用 workspace 路径：

```toml
rust-wing-core = { path = "rust-wing-core" }
rust-wing-axum = { path = "rust-wing-axum" }
rust-wing-adapter = { path = "rust-wing-adapter", features = ["redis"] }
```

## 快速开始

创建管理器，接收一个会话，并向用户发送一帧消息：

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

路由存储和节点间消息通道是两个独立概念，可以自由组合。例如路由使用 Redis
保存，节点消息使用 Kafka、NATS 或业务自定义中间件发送：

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

// 优雅关闭时：
subscriber.shutdown().await?;
wing.shutdown().await?;
# Ok(())
# }
```

这种组合需要启用 `redis` 和 `nats` feature。非 Windows 目标也可以使用配套的
`KafkaNodePublisherAdapter` 和 `KafkaNodeSubscriberAdapter`。Kafka 会为每个
`NodeId` 使用独立 Topic，每次订阅启动使用新的消费组，因此 broker 必须允许自动创建 Topic，或者在
节点启动前预先创建对应 Topic。使用 Kafka 的节点标识只能包含 ASCII 字母、数字、
`.`、`_` 或 `-`；框架自动生成的 NodeId 已经满足这个要求。

## Axum 用法

应用先完成请求认证，构建 `Identity`，然后将升级后的 WebSocket 交给 RustWing：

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

如果应用需要处理非心跳的客户端消息，可以使用 `upgrade_with_handler`。
实现 `AxumMessageHandler` 后，业务认证、授权和 payload 校验仍应保留在应用层。

如果 WebSocket 模块需要调用其他语言编写的业务系统做认证，可以实现
`AxumAuthenticator`。认证会发生在 WebSocket 升级之前；失败时直接返回 HTTP 响应，
不会创建 session：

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

WebSocket 升级辅助方法会在认证成功后检查运行时就绪状态；已知未就绪时返回
HTTP 503，不发送 101，也不创建会话。认证失败仍保留认证器的状态码。升级后的
接入仍会复查状态。若就绪状态在预检后变化，已升级连接会收到 Close 1013
（可稍后重试）；其他接入错误使用 Close 1011，且不会把内部错误详情发送给客户端。

`upgrade_with_auth` 系列默认最多等待认证 `10s`，超时返回 504；认证的 5xx 状态保留，
响应文本统一隐藏内部细节。需要 Origin 允许列表和自定义期限时，使用
`AxumAuthPolicy` 与 `upgrade_with_auth_policy`。完整规则及用户／内部管理路由分离的
可运行示例见 [认证与生产接入参考](./docs/authentication.md)。默认示例仍是演示认证。

## Warp 接入示例

[Warp 网关](./rust-wing-example/examples/warp_gateway/main.rs)直接使用 `rust-wing-core` 管理会话和路由。
它在 WebSocket 升级前检查用户凭据和 Origin，提供本人会话查询、管理员定向推送、摘流和优雅停机。
示例默认不启用，环境变量、请求格式及运行步骤见 [Warp 接入指南](./docs/warp.md)。

## 心跳协议

Axum 集成和 Warp 示例共用 `RustWing::try_handle_heartbeat_text` 处理 JSON 心跳。客户端可以发送如下心跳：

```json
{
  "type": "heartbeat",
  "event": "client_report",
  "data": {
    "client_time": 1716000000000
  }
}
```

RustWing 会回复 `heartbeat_ack` 消息，其中包含回显的客户端时间戳、服务端心跳时间戳、
配置的心跳间隔和超时时间。

## 连接体系

RustWing 默认使用 `ConnectionPolicy::UniqueClient`，即每个 `(user_id, client_id)`
组合只保留一个活跃会话。现在实际隔离维度是
`(connection_type, user_id, client_id)`，因此同一个用户和客户端可以在
`user`、`admin`、`game` 等不同连接体系中同时在线，互不顶替。

如果应用只有一个连接体系，可以使用默认快捷方法。框架内部仍然会使用
`connection_type = "default"` 保存路由：

```rust
use rust_wing_core::Identity;

let identity = Identity::default_connection("alice").with_client("browser");

wing.send_to_user("alice", frame).await?;
wing.send_to_client("alice", Some("browser"), frame).await?;
wing.broadcast(frame).await?;
```

如果一个用户只能保留一个连接，请使用 `ConnectionPolicy::UniqueUser`；如果同一客户端的重复连接也都需要保留，请使用
`ConnectionPolicy::MultiSession`。通过配置辅助方法设置常规策略，并覆盖特定连接体系：

```rust
use rust_wing_core::{ConnectionPolicy, RustWing, RustWingConfig};

let wing = RustWing::new(
    RustWingConfig::default()
        .with_default_connection_policy(ConnectionPolicy::UniqueClient)
        .with_connection_policy("game", ConnectionPolicy::MultiSession),
);
```

投递目标与连接策略相互独立：

- `send_to_user(user_id, frame)` 会发送给默认连接体系内该用户的全部活跃会话。
- `send_to_client(user_id, client_id, frame)` 会发送给默认连接体系内某个客户端槽位。
- `broadcast(frame)` 会在集群内广播给默认连接体系的全部会话。
- `send_to_user_in(connection_type, user_id, frame)` 会发送给该连接体系内该用户的全部活跃会话。
- `send_to_client_in(connection_type, user_id, client_id, frame)` 会发送给该连接体系内该用户某个客户端槽位下的全部活跃会话。
- `send_to_session(session_id, frame)` 会发送给一条精确的本地或远端会话。
- `broadcast_in(connection_type, frame)` 会在集群内广播给某个连接体系的全部会话。
- `broadcast_all(frame)` 会广播给全部本地与远端会话。
- `broadcast_local(frame)` 只广播当前节点。

### 房间与分组投递

使用 `join_room(&session, "team")` 按会话加入房间，使用 `send_to_room("team", frame).await`
发送消息。同一用户的设备独立加入，断开时自动退出，不同连接体系的同名房间互相隔离。
多个房间合并发送时按会话去重。即使开启集群，[单机接口](./rust-wing-example/examples/rooms.rs)仍只作用于当前节点。
使用 `send_to_cluster_room("team", frame).await` 可跨节点投递，迁移后的新会话需要重新授权入房。
详见[房间接口](./docs/rooms.md)、[双节点 Redis 示例](./rust-wing-example/examples/cluster_rooms.rs)和[故障恢复说明](./docs/cluster-recovery.md)。

### 断开连接

断开连接也遵循默认体系优先的命名：

- `disconnect_user(user_id, reason)` 会断开默认连接体系内该用户的全部会话。
- `disconnect_client(user_id, client_id, reason)` 会断开默认连接体系内某个客户端槽位。
- `disconnect_session(session_id, reason)` 会断开一条精确的本地或远端会话。
- `disconnect_user_in(connection_type, user_id, reason)` 会断开指定连接体系内某个用户的全部会话。
- `disconnect_client_in(connection_type, user_id, client_id, reason)` 会断开指定连接体系内某个客户端槽位。

## 外部发送接口

`rust-wing-axum` 可以暴露一个可复用 HTTP router，方便 Go、Java、PHP、Node
等业务系统调用 Rust WebSocket 网关发送消息。生产环境一定要给这个 router 加保护器：

```rust
use rust_wing_axum::{ApiKeySendApiGuard, send_api_router};
use rust_wing_core::RustWing;

fn internal_router(wing: RustWing) -> axum::Router {
    send_api_router(wing, ApiKeySendApiGuard::new("internal-secret"))
}
```

该 router 提供：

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

`/systems/{connection_type}/...` 路径中的体系会覆盖 JSON 请求体中的可选
`connection_type`。体系客户端发送接口沿用 `/send/client` 的保护器；省略
`client_id` 时只发送给未命名客户端槽位。

发送和管理接口保留错误类型：`RuntimeNotReady`、`BackendUnavailable` 返回 HTTP
503，`Timeout` 返回 HTTP 504，其余运行错误仍返回 HTTP 500。保护器的认证失败
状态码继续由保护器决定。

管理保护器默认最多等待 `10s`，超时返回 504；认证／授权 5xx 响应使用通用文本。
空配置 API key 被拒绝，重复凭据头返回 400。保护器是整组管理权限，面向用户的目标
授权应由业务接口执行，参见 [接入参考](./docs/authentication.md)。

普通消息的按用户发送、按客户端发送及集群广播会先向本地队列入队，再发现远端目标。
如果本地已有会话接受消息，而后续 Presence 查询失败或超时，核心返回
`RustWingError::PartialDelivery { report, source }`，保留已完成的本地入队数量和
原始错误。发送方法的 `Result<DeliveryReport>` 签名不变；穷举匹配 `RustWingError`
的代码需要处理新增分支。没有本地帧入队时，仍返回原始错误。

HTTP 接口对这种部分成功保留原始原因对应的状态码，例如查询超时仍为 504，响应体为：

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

这里的 `remote_failures = 0` 表示尚未尝试远端发布，不表示所有远端目标已成功或没有
远端接收者。已完成目标发现后的远端发布失败仍通过原有 `DeliveryReport.remote_failures`
报告。成功响应和未产生本地入队的错误响应格式保持不变。

部分成功后不要直接重试整个请求，否则已接受消息的本地会话可能收到重复消息。
应用需要重试时，应使用业务消息标识及接收端去重；框架不自动补发，不承诺恰好一次
投递。本地入队与远端发布均不代表客户端收到或业务处理完成。取消 future 或 HTTP
连接中断时，调用方也可能收不到已有进度。本规则针对普通消息；Close 帧仍走断开
连接流程，其错误不提供上述部分投递报告。

需要业务确认时，可用 `MessageId::generate()` 为每条通知生成一次标识，在重试时复用。
[可靠消息示例](./rust-wing-example/examples/reliable_delivery.rs)演示远端发布失败、手机断线和处理确认丢失后，
如何只补发给未确认设备。示例使用内存状态，运行无需外部服务。详见[确认语义与方案取舍](./docs/reliable-delivery.md)。

健康与本地诊断接口沿用 router 的保护器。`/health/live` 在 HTTP 服务仍可响应时
返回 200，即使核心运行时已停止；`/health/ready` 仅在核心接入条件满足时返回 200，
否则返回 503，并保留 JSON 健康快照。它们不主动查询后端，使用最近报告的租约和
订阅器就绪状态。维护任务是否运行独立展示，不额外改变现有接入策略。

`/metrics` 以 Prometheus 文本格式导出本地计数和缓存健康状态，沿用同一保护器，
采集不访问集群后端；降级或摘流时仍可采集。用户计数使用跨体系引用索引，不再扫描
全部会话。日志配置、指标语义和告警示例见 [线上可观测性](./docs/observability.md)。

`RuntimeHealth` 包含 `node_subscriber_ready`、`node_lease_healthy`、维护任务标记和
最近的租约依赖错误。完整订阅器状态可通过 `DistributedRustWing::health()` 获取；
托管运行时还提供 `subscriber_status()` 和 `subscriber_stats()` 查询生命周期与消费计数。

`/stats` 保留实时集群查询语义，后端故障时可能失败。`/stats/local` 对应
`stats_snapshot()`，不访问外部基础设施；其中 `cluster_nodes` 和 `cluster_routes`
是基于本地配置与连接数的估计。以下本地字段同时出现在两种统计快照中：

| 字段 | 含义 |
| --- | --- |
| `active_transports` | 尚未完全退出的托管传输任务，包括关闭中的任务。 |
| `pending_presence_cleanup` | 等待确认删除的精确路由数。 |
| `presence_cleanup_retries_total` | 每次清理调用内实际开始的自动重试次数，不含该次调用的首次尝试；退避期间被取消不计数。 |
| `presence_cleanup_failures_total` | 用尽全部尝试后失败的清理调用数，不是唯一失败会话数。 |
| `presence_cleanup_last_error` | 最近一次最终失败及 SessionId；恢复后仍保留，查看当前积压请使用待清理数。 |
| `outbound_queue_full_disconnects_total` | 因队列已满而断开的会话数，每次会话移除只计一次。 |
| `maintenance_errors_total` | 托管维护中失败的单会话操作数；失败不阻止处理本轮其余会话。 |
| `maintenance_last_error` | 最近一次维护失败及 SessionId，恢复后保留。 |

累计计数在恢复后不清零。清理积压及历史错误用于诊断，不单独改变接入就绪状态。

`maintenance_sessions_reaped_total` 会立即统计本地移除，包括后续分布式删除失败或
被取消的会话。相应路由保留在待清理队列中，可继续重试。

外部消息组件使用同一套目标模型，也可以通过 `disconnect_user`、
`disconnect_client`、`disconnect_session` 目标断开用户、客户端槽位或精确会话。

## 协议校验与流量指标

`OutboundFrame::validate()` 拒绝无效 UTF-8 文本及关闭原因、超过 125 字节的 Ping/Pong
负载，以及超过 123 个 UTF-8 字节的关闭原因。core 投递在路由或变更接收方前校验，
直接 `Session::enqueue` 也会校验。Axum 转换遇到非法文本返回错误，不再静默替换。
不返回错误的 `Session::close` 诊断路径仍会修复编码并截断关闭原因。

内置心跳只接受协议版本 1，省略版本时使用默认版本。不支持的版本在刷新活跃状态或
生成确认前被拒绝，Axum 使用 Close 1008。业务消息的版本仍由应用处理。HTTP 发送
接口将非法帧及不支持的版本映射为 400。

同一管理器的所有会话共用流量累计值，会话移除后仍保留。本地和详细统计接口均提供：

| 指标 | 语义 |
| --- | --- |
| `outbound_frames_enqueued_total`、`outbound_bytes_enqueued_total` | 成功的 `Session::enqueue` 调用数及负载字节，包含处理器直接入队、心跳确认和探测。 |
| `outbound_frames_failed_total` | 失败的 `Session::enqueue` 调用数，包含校验失败及队列拒绝。 |
| `inbound_frames_accepted_total`、`inbound_bytes_accepted_total` | 通过 `Session::check_inbound` 的消息数及负载字节。 |
| `inbound_frames_rejected_total`、`inbound_rate_limited_total` | 入站预算检查失败数及其中的速率超限数。 |
| `outbound_frames_written_total`、`outbound_bytes_written_total` | Axum 显式写入成功数及其负载字节。 |
| `outbound_write_failures_total` | 以错误、超时、取消或 panic 结束的显式写入尝试。 |

入站接受表示通过资源检查，发生在业务及协议校验之前。这里按逻辑消息计数，不是
WebSocket 物理分片数；字节数不包含帧头或 TLS 开销。入队前被 API 校验拒绝的请求
直接返回错误，不增加队列尝试计数。内部关闭唤醒不计入入队指标，显式关闭写入计入
写入指标；接入前的写入、底层自动 Pong 或 Close 响应刷出不计入。写端成功完成不代表
客户端确认或用户已读。

自定义传输适配器应通过 `Session::record_transport_write(payload_bytes, success)`
对每次显式写入报告一次。使用内置 Axum 集成时无需重复报告。各计数使用原子快照，
跨字段读取不提供事务一致的账本语义。

## 部署与滚动更新

`wing.start_draining()` 不可逆地停止新接入，就绪检查返回 503；已有连接、路由、节点
租约和订阅继续运行。等待入口摘流传播后，再调用托管运行时的 `shutdown()`。
`RuntimeStatus` 新增 `Draining`，下游穷举匹配状态的代码需增加对应分支。

示例处理 Ctrl+C 和 Unix SIGTERM，先等待 5 秒传播，再分别限制运行时及 HTTP 关闭时间。
详见[部署说明](./docs/deployment.md)及 [Nginx WSS 配置](./docs/nginx-wss.conf)，包括
关闭预算、探测认证、代理配置和客户端重连职责。

## 资源限制

`RustWingConfig::limits` 配置 core 会话与 Axum 传输共用的资源预算。建议通过
`RustWing::from_config` 或 `with_cluster_checked` 校验配置。

| 配置 | 默认值 | 范围 |
| --- | --- | --- |
| `max_connections` | 10,000 | 每个管理器未关闭会话与接入预留槽位之和。 |
| `max_concurrent_admissions` | 128 | 正在进行的接入操作，包含等待用户锁的操作。 |
| `max_message_bytes` | 64 KiB | 单条入站与出站消息的负载上限。 |
| `max_queue_bytes` | 4 MiB | 每会话出站队列的保守负载预算。 |
| `inbound_messages_per_second` | 120 | 每连接消息令牌容量及每秒补充量。 |
| `inbound_bytes_per_second` | 1 MiB | 每连接字节令牌容量及每秒补充量。 |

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

保持原生 Tokio 出站接收器。每个槽位预留单条最大消息的空间，因此实际容量为
`min(write_queue_capacity, max_queue_bytes / max_message_bytes)`。小消息仍占一个
完整槽位。该预算限制排队负载字节，不包含分配开销、正在写出的帧、TLS 和网络缓冲。
所有预算必须为正，队列预算及入站字节令牌容量必须容纳一条最大消息。

接入过载立即返回 `CapacityExceeded`。会话关闭或接入回滚即释放槽位，应用保留旧句柄
不影响释放。达到上限时，同用户替换也会在关闭旧会话前被拒绝。此限制不统计关闭中的
socket、HTTP 握手、认证以及其他管理器实例，这些资源需由网关或应用限流。默认会话
上限是接入策略，不代表已验证的承载量。

发送超大负载会在路由前返回 `MessageTooLarge`，保留接收方连接。Axum 配置 WebSocket
消息与帧大小限制，并在刷新活跃状态或调用业务处理器前计量文本、二进制、Ping 和 Pong。
两种令牌连续补充，允许的初始突发量等于容量。超限会关闭连接，检测到消息速率超限时
使用关闭码 1008。自定义传输应对每条接收消息调用一次 `Session::check_inbound`。
限流按连接计量，不是跨连接的用户配额。HTTP 发送接口将超大消息映射为 413、速率
错误映射为 429、接入容量错误映射为 503。

异步本地扇出先向健康会话入队，再等待失败会话的在线状态清理；每次最多 16 个清理
任务。取消后，未完成路由保留用于 `retry_presence_cleanup`。调用返回前仍等待清理，
远端发布在本地阶段之后执行。

## 集群路由

集群路由默认关闭。启用后，RustWing 会把活跃路由注册到在线状态存储中，并通过节点发布器
发布跨节点消息。

每次节点发布最多等待 `10s`。超时计为发布失败，多节点投递仍继续处理其他节点，
并通过 `remote_failures` 报告失败数。每次数据扇出最多并发发布到 16 个节点，取消
扇出时会中止进行中的发布任务。这是单节点期限，不是整个广播的总期限；断开操作
仍按精确路由顺序处理。后端超时不代表远端一定未收到消息，核心不会自动重发。

路由仲裁、续期、查询和远端路由删除的单次后端调用均有 `10s` 期限。接入失败或
超时会回滚本地状态并保留精确路由清理责任。自定义存储必须保证：future 取消后
继续执行的写入先于后续精确会话删除完成，续期不得重建已删除路由。这些期限限制
单次后端调用，不限制整个多路由操作或等待接入锁的时间。Axum 在活跃续期后重新
检查关闭状态，已被隔离的会话不会继续派发触发该次续期的业务消息或心跳确认。

用于进程内测试或本地实验时，可以使用内存后端：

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

如果使用 Redis 路由，推荐使用 adapter crate 提供的托管运行时。它会创建
Redis 在线状态存储、节点发布器和当前节点订阅任务，并返回可直接使用的 `RustWing`：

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

    // 服务优雅退出时：
    runtime.shutdown().await?;

    Ok(())
}
```

在线路由存储与节点消息传输可以使用不同的基础设施。需要由框架统一管理生命周期时，
使用 `DistributedRustWing`。它固定使用 Redis 存储 Presence 和 NodeId 租约，同时在
Redis、NATS、Kafka 中选择一种节点消息传输，并统一启动、关闭对应订阅任务：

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
// 使用 wing 接收 WebSocket 会话并发送消息。

runtime.shutdown().await?;
# Ok(())
# }
```

使用这个例子需要启用 `redis` 和 `nats` feature。把 NATS 配置替换成
`RedisPublisherConfig` 或 `KafkaPublisherConfig`，即可选择另外两种消息传输；Kafka
当前只在非 Windows 目标提供真实实现。

Kafka 节点通道是实时传输，不是离线信箱。每次订阅启动生成带唯一后缀的消费组，
使用 `auto.offset.reset=latest`，不保存消费检查点。启动前的历史消息（含旧 Close 帧）
不会回放到复用 NodeId 的新会话；同一管理器重启订阅也会跳过停机积压。只有订阅
就绪后的新消息才应依赖此通道。断线、重新分配及消费者重启可能丢失消息，需要离线
恢复的业务应另行保存消息并在客户端重连后补拉。消费组完整名称包含前缀、NodeId 和
生成的唯一后缀，校验上限为 249 字节。

Kafka 外部业务消息消费者采用另一套规则：关闭自动提交和自动存储 offset，逐条处理，
至少一个目标接受消息且 `remote_failures == 0` 后，才同步确认该条记录的 `offset + 1`。
同步提交在阻塞任务中执行，不占用 Tokio 执行线程。解析错误、缺失 payload、零接收者、
投递错误、部分远端失败或提交错误都会停止整个消费者任务，错误包含 topic、partition
和 offset；失败之后不再处理下一条记录，也不提交预取位置。底层消费错误同样终止任务。

保留 `spawn_kafka_external_message_consumer(...)` 返回的句柄，并通过
`handle.join().await` 观察失败。修复后使用相同 `group_id` 重启，从最后确认位置继续；
没有提交记录时从最早保留消息开始。坏消息需要由运维修复或明确调整消费位置，框架
不会自动跳过或创建死信队列。释放句柄、调用 `stop()` 或取消 `join()` 都会中止消费。

确认仅依赖网关报告的入队／发布结果，不代表所有客户端收到或业务处理完成；报告也
不枚举本地拒绝的会话。部分投递或提交结果不确定时，重启可能重复发送，业务必须
使用消息标识去重。`stats().snapshot().delivered` 统计网关接受，即使后续提交失败
仍会保留该计数；提交失败由 `join()` 返回。Kafka 保留期限、offset 过期或人为改组
会影响恢复范围，不能据此宣称端到端至少一次或恰好一次投递。

如果应用需要分别控制 Redis key 前缀、频道前缀、订阅任务或接入自定义中间件，仍然
可以使用 `rust_wing_from_adapters(...)` 或 `redis_cluster_parts_from_config(...)`
手动组装 cluster 和 subscriber。

Redis Presence 和 Redis 节点消息都可以通过 `RedisDeployment` 使用单节点、Cluster
或 Sentinel 部署：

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

v3 Presence Key 使用同一个 Redis Cluster Hash Slot，保证多 Key 路由更新仍然原子。
用户路由 Key 包含连接体系的 UTF-8 字节长度，保证 `("a:b", "c")` 与
`("a", "b:c")` 等组合保持独立。Session 索引替代了跨节点 `SCAN`；这个方案优先
保证正确性和故障转移，不会把 Presence 数据分散到多个 Slot。

v3 命名空间不读取或迁移 v2 Key。升级时须先停止全部旧节点，再统一启动新节点并
让客户端重连；v2 和 v3 节点不能混跑。旧 v2 Redis 数据不会被自动删除。

每次调用 `RustWingConfig::default()` 都会生成一个 `node-<UUID v7>` 标识。
需要稳定且易读的值时，可以通过 `with_node_id(...)` 显式设置；也可以使用
`RustWingConfig::from_env()`，让 `RUST_WING_NODE_ID` 覆盖自动生成值：

```rust
let wing = RustWing::new(RustWingConfig::from_env());
```

推荐取值：

| 环境 | 推荐 `node_id` |
| --- | --- |
| Kubernetes | Pod Name，例如 `rust-wing-ws-0` 或 Deployment 生成的 Pod 名。 |
| Docker Compose | 容器 hostname 或容器名。 |
| 裸机部署 | `hostname:port`，避免同一机器多实例冲突。 |
| 云服务器 | 优先使用 instance id 加端口。 |
| 本地开发 | 默认使用自动生成值，需要稳定名称时再显式设置。 |

集群启动应使用 `RustWing::with_cluster_checked(...)` 或 adapter 提供的托管运行时。
无论 `node_id` 是自动生成还是用户配置，集群启动都会注册并持续刷新短期节点租约；
如果同一个值已经被另一个活跃实例占用，会直接返回错误。广播路由只会使用仍持有
有效租约的节点，因此旧节点记录不会继续接收新的集群信封。

租约按 `cluster.node_lease_ttl` 的三分之一间隔续期：默认 `30s` TTL 每 `10s`
刷新，`60ms` TTL 则每 `20ms` 刷新。设置 TTL 时应为后端延迟和任务调度延迟留出余量。

单次租约注册或续期最多等待一个刷新周期。续期失败或超时会使运行时变为未就绪，
确认续期成功后恢复。就绪检查还使用从最近一次确认写入开始计算的保守过期时刻，
因此刷新任务延迟也不会让已过期的租约继续显示健康。关闭可直接打断进行中的续期。

核心校验式启动和托管订阅器准备会在失败时回滚已获取的资源。取消这些 future 时，
会按正常关闭期限调度有界清理；这需要 Tokio 运行时继续存活，清理无法完成时由租约
TTL 兜底。显式启动失败会同时保留原始错误和回滚失败原因。自定义在线存储必须保证：
取消后仍继续执行的租约写入，先于归属匹配的注销完成，避免迟到写入重新创建已清理的租约。

路由在存储内部绑定注册时的租约实例。同一个 `NodeId` 被新实例接管后，旧路由
不再可查询或续期，旧实例也不能仲裁新路由。缺少实例归属元数据的旧 Redis 路由
按失效处理，升级时应统一更新节点并让客户端重连。

自定义 `PresenceStore` 或 `PresenceStoreAdapter` 应实现 `claim_for_instance` 和
`touch_for_instance`，在同一次原子操作内校验租约归属。默认实现保留旧契约的调用
兼容性；完整的实例隔离需要后端自行实现。内置内存和 Redis 存储已实现该校验。

内置节点订阅器会把启动、重连、失败和停止状态同步到核心管理器。订阅器未就绪时，
通过 `wing_clone()` 获取的句柄也会拒绝新连接；恢复就绪后可继续接入。
自定义订阅器应通过 `set_node_subscriber_ready(...)` 同步自己的就绪状态。

服务优雅关闭时调用 `shutdown().await`，用于等待进行中的接入、注销本地会话并
释放节点租约。关闭过程中尚未完成的接入会回滚并返回未就绪错误：

```rust
let closed = wing.shutdown().await?;
```

`shutdown()` 默认最多等待 10 秒，也可以用 `shutdown_with_timeout(Duration)` 指定
整个核心关闭流程的期限。关闭成功前会等待 Axum 托管的实际传输任务退出；超时会
取消剩余传输任务并返回 `RustWingError::Timeout`。清理失败或超时后运行时保持
`Stopping`，可以再次调用关闭方法继续清理。分布式托管运行时会在核心关闭后，
额外限时 10 秒停止节点订阅器。

Axum 的数据帧和主动 Close 帧写入均有 10 秒期限。收到客户端 Close 后，会在
1 秒内刷出协议栈排队的关闭响应，期限包含等待写端锁的时间。服务端主动发出
Close 后，最多再等待 1 秒接收对端确认，然后取消剩余读任务并清理连接。关闭
阶段不再派发新的业务消息或处理框架心跳。

自定义框架集成可以通过
`spawn_session_transport` 托管整个传输生命周期。future 正常返回时自动注销会话；
任务被取消或 panic 时自动关闭会话并安排精确路由清理。集成层若已显式调用
`unregister_with_cause`，其断开原因会保留，自动清理不会重复发出断开事件。

核心关闭会等待全部托管传输退出，再检查一次待清理路由，最后释放节点租约。
已完成删除的记录不会被延迟执行的后台任务重新加入。清理失败仍保留待重试记录，
并且不会报告关闭成功。 需要确认外部路由已清理时，应显式调用 `shutdown()`；
句柄的 Drop 不提供异步清理完成保证。

每次 Presence 清理调用最多尝试 3 次，每次最多等待 1 秒，重试退避分别为 50 和 100 毫秒。
本地连接关闭和断开事件不等待后端删除；失败或被取消的清理会保留，使用
`pending_presence_cleanup_count()` 查看数量，或调用 `retry_presence_cleanup().await`
再次尝试。重试不会重复发出断开事件，后端最终错误仍通过 `Result` 返回。

启用 `maintenance.enabled` 时，集群运行时还会通过独立的维护循环自动重试遗留路由。
每轮最多扫描 `min(maintenance.max_cleanup_per_tick, 16)` 条记录，最多执行 16 个
后端清理任务。固定每轮扫描终点，避免持续新增路由推迟旧路由复查。自动重试跳过
正在清理的路由；手动重试和关闭流程等待同一路由锁，避免并发重复删除。取消会释放
该锁并保留清理责任。

首次延后等待使用 `maintenance.interval`（默认 15 秒），限制在 1 毫秒到 5 分钟之间。
每轮清理未成功或被取消后，下一轮等待时间逐步翻倍，最多 5 分钟。实际尝试还取决于
扫描间隔和积压量，不代表恢复期限。手动重试和关闭清理不受该退避限制。关闭维护会
禁用自动重放。长期后端故障可通过待清理数量及现有失败计数监控。关闭运行时会先
取消两个维护循环，再排空遗留清理。

会话失活与存活探测超时使用单调时钟判断，调整系统时间不会影响判断。会话快照和
心跳确认仍保留原有 Unix 毫秒时间戳格式。

`accept(...)` 的 future 被取消时，框架会立即关闭并移除尚未完成接入的本地会话，
按精确 SessionId 安排路由删除；该会话不会发出 `Connected` 事件。删除失败仍保留
在上述待清理列表中。自定义后端若会在 future 取消后继续提交写入，应保证后续
精确删除与这些写入的顺序；无法确认的远端状态仍需依靠清理重试和路由 TTL 恢复。

外部消息消费者的 `delivered` 只统计至少一个目标接受、且没有已报告远端发布失败的
请求。零投递结果和远端部分失败计入 `deliver_failed`，原始 `DeliveryReport` 仍会
返回。本地入队、远端发布和客户端实际收到是不同阶段；这些计数不表示客户端 ACK。
Redis 节点频道没有订阅者时会报告发布失败。

维护扫描使用额外的有序会话标识索引，按游标直接取得下一批，不再从注册表开头
遍历跳过前面的条目。每轮固定扫描终点，持续接入不会无限推迟已有会话的复查。
单批索引读取开销约为 `O(log N + B)`，额外索引占用 `O(N)` 内存，`B` 为扫描批量。

广播通过 `PresenceStore::broadcast_nodes` 或对应 adapter 方法获取去重的目标节点。
默认实现兼容已有存储；Redis 使用 `SSCAN` 分页读取现有会话索引，并通过每批最多
256 个 key 的 `MGET` 读取路由和核验节点租约。`SSCAN COUNT` 是分页提示，不是
响应大小的硬上限。广播只保留节点实例候选，完整状态查询仍会返回全部有效路由。
该优化减少网络往返，Redis 总扫描量仍随会话数增长；并发变更下分页查询不是原子快照。

## 配置项

| 字段 | 默认值 | 作用 |
| --- | --- | --- |
| `node_id` | 自动生成 `node-<UUID v7>`，或通过 `from_env()` 读取 `RUST_WING_NODE_ID` | 标识当前服务节点。 |
| `heartbeat_interval` | `30s` | 返回给客户端的心跳间隔。 |
| `heartbeat_timeout` | `90s` | 会话可被回收前允许的不活跃窗口。 |
| `write_queue_capacity` | `64` | 每个会话的有界出站队列容量。 |
| `default_connection_policy` | `UniqueClient` | 控制没有体系级覆盖时的会话共存方式。 |
| `connection_policies` | 空 | 覆盖特定连接体系的会话共存策略。 |
| `cluster.enabled` | `false` | 在注入 adapter 集群依赖后启用在线状态注册和远程路由。 |
| `cluster.route_ttl` | `90s` | 分布式路由记录的有效期。 |
| `cluster.node_lease_ttl` | `30s` | 重复节点保护租约的有效期。 |

`RustWingConfig::normalized()` 会把空值或零值替换为安全默认值。
`from_config(...)` 和 `with_cluster_checked(...)` 会在创建管理器前归一化并校验配置，
包括 Tokio 通道的容量上限。配置来自应用输入时，建议使用这些校验式构造方法。
Redis 和分布式托管运行时会启用集群路由，并在建立后端连接前校验所有传入配置。
`rust-wing-core` 不通过配置选择 Redis、Kafka、NATS 或 Memory 后端。分布式路由存储和节点消息通道由 `rust-wing-adapter` 注入，因此可以自由组合，例如 Redis 存路由、Kafka/NATS 传节点消息。

## 开发

本仓库使用 Cargo workspace：

```bash
cargo fmt --all
cargo check --workspace
cargo test
```

修改基础设施适配器时，可以运行对应 feature 测试：

```bash
cargo test -p rust-wing-adapter --features redis
cargo test -p rust-wing-adapter --features nats
cargo test -p rust-wing-adapter --features kafka
```

Axum 的真实 socket 集成测试可单独运行：

```bash
cargo test -p rust-wing-axum --test websocket
```

测试仅绑定 `127.0.0.1` 的随机临时端口，并在结束或断言失败时停止测试服务；
覆盖升级拒绝、认证、Ping/Pong、心跳、业务消息、关闭握手与异常断开。

运行 `cargo test -p rust-wing-core --test load` 可执行有界负载冒烟测试：覆盖 512 个
并发会话的快慢消费者隔离，以及 256 个托管传输批量关闭后的路由清理。这些测试
验证正确性，不作为吞吐量或生产容量基准。

真实 WS 性能测量使用独立的 `capacity` 示例，覆盖 Echo、广播和空闲连接，输出连接
就绪耗时、P50/P95/P99、服务端 CPU／驻留内存及清理结果。构建、参数、JSON 报告
解释和逐级容量实验步骤见 [性能与容量基线](./docs/performance.md)。大规模负载须
显式运行；CI 仅执行小规模正确性检查，不设置性能阈值。

真实消息组件测试默认忽略。准备独立测试实例后，可在 PowerShell 中执行：

```powershell
$env:RUST_WING_TEST_REDIS_URL = 'redis://127.0.0.1:6379'
cargo test -p rust-wing-adapter --features redis --test broker_lifecycle -- --ignored --skip redis_sentinel_recovers_after_promotion
cargo test -p rust-wing-adapter --features redis --lib -- --ignored
$env:RUST_WING_TEST_NATS_URL = 'nats://127.0.0.1:4222'
cargo test -p rust-wing-adapter --features nats --test broker_lifecycle -- --ignored
```

Redis/NATS 断线测试要求使用单节点明文 TCP 实例。临时本地代理仅断开测试自己的连接，
验证接入降级、自动恢复和恢复后投递。Redis 还覆盖租约失效后的房间成员迁移、托管双节点
远程投递和已释放节点标识的立即复用。代理自身有无需消息组件即可执行的本地测试。
[Sentinel 场景](./docs/cluster-recovery.md)需在专用环境单独运行，并由环境管理者切主。

Kafka 测试需在非 Windows 主机设置 `RUST_WING_TEST_KAFKA_BROKERS`，再执行
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_restarts_and_delivers -- --ignored`，
验证消费者重启和投递。消息组件宕机恢复采用独立的人工控制测试：执行
`cargo test -p rust-wing-adapter --features kafka --test broker_lifecycle kafka_subscriber_recovers_after_operator_outage -- --ignored --nocapture`，
根据提示停止并重启专用测试 Kafka，验证接入降级，以及发送下一条消息前的空闲恢复。
Kafka 元数据可能重定向连接，因此 Redis/NATS 的代理测试不能提供等效的故障注入。
Kafka 测试要求允许自动创建 topic，测试后留下独立的 `rust-wing-test.node-*` topic
和消费组，供测试实例清理。
TLS、消息组件集群故障转移和生产规模容量仍需单独的环境验证。

Kafka 校验式订阅启动最多等待 `15s` 就绪。就绪判断使用每秒一次的 librdkafka 统计：
消费组分配稳定且非空、分区已知并处于拉取状态、对应拉取 broker 的连接正常。
重平衡和错误回调会停止接入，缓冲的业务消息不能覆盖该状态。空 topic 无需业务消息
也可就绪。节点 topic 应预先创建，或允许 broker 自动创建；节点消费者已开启客户端
的自动创建选项。

非 Windows 主机可运行 `cargo test -p rust-wing-adapter --features kafka --test kafka_readiness`，
通过临时原生模拟集群验证空闲分配、断线及无消息恢复，无需外部 Kafka 实例；该测试
仅覆盖模拟实现支持的协议范围。`.github/workflows/ci.yml` 已配置 Windows/Linux
默认及全 feature 测试、独立 adapter feature 检查。Linux 任务会构建并测试原生 Kafka
实现，Windows 检查明确的不可用接口；这些任务需将 workflow 推送到 GitHub 后运行。

同样在非 Windows 主机运行
`cargo test -p rust-wing-adapter --features kafka --test kafka_delivery`，验证精确提交
位置、投递失败后的同组重启、首条坏消息保留，以及复用 NodeId 时跳过旧消息和旧
Close 帧。未设置 `RUST_WING_TEST_KAFKA_BROKERS` 时使用原生模拟集群；设置后在
指定真实 Kafka 上运行同一组断言，需要创建 topic 的权限。每次测试创建独立的
`rust-wing-test.*` topic，测试环境负责清理。Windows 排除这些原生测试，仅运行
可移植的投递／确认顺序和句柄生命周期测试。

CI 的独立 `brokers` 任务在 Linux 上启动 Redis 7.4.2、NATS 2.10.26 和 Kafka 3.9.1
临时服务。它检查 Redis 路由接管与分页、Redis/NATS 订阅断线恢复、三种传输的双节点
投递与 NodeId 释放复用、Kafka offset 恢复和历史消息隔离，以及真实 Kafka 停机后
无需业务消息的就绪恢复。服务有启动检查，失败时输出消息组件日志；该任务会实际
执行选定的 ignored 测试，不依赖外部账号或凭据。工作流推送后才会在 GitHub 执行。

双节点 NATS/Kafka 测试位于 `distributed_transports`。设置测试 Redis 和对应消息组件
环境变量后，运行：

```sh
cargo test -p rust-wing-adapter --features redis,nats --test distributed_transports -- --ignored
# Kafka requires a non-Windows host Kafka 需要非 Windows 主机
cargo test -p rust-wing-adapter --features redis,kafka --test distributed_transports -- --ignored
```

Kafka 停机测试仍支持上述人工操作方式。CI 使用 `.github/scripts/kafka-outage.sh`
控制专用临时容器：设置 `KAFKA_CONTAINER` 为其容器 ID，并设置
`RUST_WING_TEST_KAFKA_BROKERS` 后，在 Linux 上用 Bash 运行脚本。脚本通过
`RUST_WING_TEST_KAFKA_CONTROL_DIR` 中的阶段文件与测试协调，只在观察到连接降级后
恢复容器；测试失败时也会尝试重新启动容器并终止测试进程。不要把该脚本指向共享
或生产 Kafka。自动化覆盖单节点明文服务，不代表已验证 TLS、集群故障转移或生产容量。

## 贡献

项目仍处于早期阶段，欢迎参与一起打磨。请保持改动聚焦，为行为变化补充测试，
并在提交 pull request 前运行格式化。

适合贡献的方向：

- 面向真实应用的完整示例。
- 更多 Web 框架集成。
- 更完善的 Redis 生产部署文档。
- tracing、metrics 和运维钩子。
- 实测 Redis 切主期间的投递失败和恢复耗时。

## 安全说明

RustWing 负责连接基础设施，不负责应用信任边界。应用应在创建 `Identity` 前完成
WebSocket 请求认证，校验所有业务 payload，并在向用户投递消息前执行授权检查。

## 许可证

本项目使用 [LICENSE](./LICENSE) 中声明的许可证条款。

