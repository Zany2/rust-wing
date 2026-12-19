# RustWing 运行时参考

[返回首页](../README_zh.md) · [English](./runtime-reference.md) · [集群恢复](./cluster-recovery.md)

本页说明 HTTP 投递报告、指标、资源预算与集群后端的行为。Rust 示例依赖见首页，按各节启用适配器特性。

## Axum WebSocket 路由

向路由传入应用的认证器和业务消息处理器。认证器应先验证凭据，再返回可信的 `Identity`。浏览器接入可通过 `upgrade_with_auth_policy` 明确限制允许的 Origin。参见[鉴权示例](../rust-wing-example/examples/authenticated.rs)。

```rust
use axum::{Router, extract::ws::WebSocketUpgrade, http::{HeaderMap, Uri}, routing::get};
use rust_wing_axum::{AxumAuthContext, AxumAuthenticator, AxumMessageHandler, upgrade_with_auth};
use rust_wing_core::RustWing;

pub fn websocket_routes<A, H>(wing: RustWing, auth: A, handler: H) -> Router
where
    A: AxumAuthenticator + Clone,
    H: AxumMessageHandler + Clone,
{
    Router::new().route(
        "/ws",
        get(move |ws: WebSocketUpgrade, headers: HeaderMap, uri: Uri| {
            upgrade_with_auth(
                ws,
                wing.clone(),
                AxumAuthContext { headers, uri },
                auth.clone(),
                handler.clone(),
            )
        }),
    )
}
```

认证默认期限为 10 秒，超时返回 HTTP 504。认证失败保留认证器指定的状态码，5xx 响应隐藏内部细节。升级助手在认证通过后检查就绪状态。若 HTTP 101 后就绪状态发生变化，接入失败可返回 Close 1013，其他接入错误使用 Close 1011。

## 外部发送接口

`rust-wing-axum` 可以暴露一个可复用 HTTP router，方便 Go、Java、PHP、Node
等业务系统调用 Rust WebSocket 网关发送消息。生产环境一定要给这个 router 加保护器：

```rust
use rust_wing_axum::{ApiKeySendApiGuard, send_api_router};
use rust_wing_core::RustWing;

pub fn internal_router(wing: RustWing, key: String) -> axum::Router {
    send_api_router(wing, ApiKeySendApiGuard::new(key))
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

发送接口将非法帧或不支持的版本映射为 400，消息过大为 413，速率超限为 429，容量不足、未就绪或后端不可用为 503，超时为 504。其他运行错误返回 500。保护器可以指定认证失败状态码。

管理保护器默认最多等待 `10s`，超时返回 504；认证／授权 5xx 响应使用通用文本。
空配置 API key 被拒绝，重复凭据头返回 400。保护器是整组管理权限，面向用户的目标
授权应由业务接口执行，参见 [接入参考](./authentication.md)。

### 部分投递成功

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
[可靠消息示例](../rust-wing-example/examples/reliable_delivery.rs)演示远端发布失败、手机断线和处理确认丢失后，
如何只补发给未确认设备。示例使用内存状态，运行无需外部服务。详见[确认语义与方案取舍](./reliable-delivery.md)。

### 健康状态与统计

健康与本地诊断接口沿用 router 的保护器。`/health/live` 在 HTTP 服务仍可响应时
返回 200，即使核心运行时已停止；`/health/ready` 仅在核心接入条件满足时返回 200，
否则返回 503，并保留 JSON 健康快照。它们不主动查询后端，使用最近报告的租约和
订阅器就绪状态。维护任务是否运行独立展示，不额外改变现有接入策略。

`/metrics` 以 Prometheus 文本格式导出本地计数和缓存健康状态，沿用同一保护器，
采集不访问集群后端；降级或摘流时仍可采集。用户计数使用跨体系引用索引，不再扫描
全部会话。日志配置、指标语义和告警示例见 [线上可观测性](./observability.md)。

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

fn main() -> rust_wing_core::Result<()> {
    let config = RustWingConfig::default().with_resource_limits(ResourceLimits {
        max_connections: 20_000,
        max_message_bytes: 32 * 1024,
        max_queue_bytes: 1024 * 1024,
        ..ResourceLimits::default()
    });
    config.validate()
}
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

### 进程内示例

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

    wing.shutdown().await?;
    Ok(())
}
```

### 托管 Redis 和 NATS 运行时

第一个示例启用 `redis`，第二个示例启用 `redis,nats`。请替换示例地址，并为每个实例设置独立的节点标识。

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

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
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
    println!("Ready: {}", wing.is_ready());

    runtime.shutdown().await?;
    Ok(())
}
```

使用这个例子需要启用 `redis` 和 `nats` feature。把 NATS 配置替换成
`RedisPublisherConfig` 或 `KafkaPublisherConfig`，即可选择另外两种消息传输；Kafka
当前只在非 Windows 目标提供真实实现。

### 手动组合

自行管理订阅时，发布器和订阅器应使用相同的传输组件。下例启用 `redis,nats`。

```rust
use rust_wing_adapter::{
    NatsNodePublisherAdapter, NatsNodeSubscriberAdapter, NatsPublisherConfig,
    RedisPresenceAdapter, RedisPresenceConfig, rust_wing_from_adapters,
};
use rust_wing_core::RustWingConfig;

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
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

    let core_result = wing.shutdown().await;
    subscriber.shutdown().await?;
    core_result?;
    Ok(())
}
```

这种组合需要启用 `redis` 和 `nats` feature。非 Windows 目标也可以使用配套的
`KafkaNodePublisherAdapter` 和 `KafkaNodeSubscriberAdapter`。Kafka 会为每个
`NodeId` 使用独立 Topic，每次订阅启动使用新的消费组，因此 broker 必须允许自动创建 Topic，或者在
节点启动前预先创建对应 Topic。使用 Kafka 的节点标识只能包含 ASCII 字母、数字、
`.`、`_` 或 `-`；框架自动生成的 NodeId 已经满足这个要求。

如果应用需要分别控制 Redis key 前缀、频道前缀、订阅任务或接入自定义中间件，仍然
可以使用 `rust_wing_from_adapters(...)` 或 `redis_cluster_parts_from_config(...)`
手动组装 cluster 和 subscriber。

### Kafka 消费位点与恢复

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

### Redis Cluster 与 Sentinel

Redis Presence 和 Redis 节点消息都可以通过 `RedisDeployment` 使用单节点、Cluster
或 Sentinel 部署：

```rust
use rust_wing_adapter::{
    RedisDeployment, RedisPresenceConfig, RedisPublisherConfig,
    RedisSentinelConfig,
};

fn main() {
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
        ),
    );
    let sentinel_presence = RedisPresenceConfig::from_deployment(sentinel.clone());
    let sentinel_publisher = RedisPublisherConfig::from_deployment(sentinel);
    let _ = (cluster_presence, cluster_publisher, sentinel_presence, sentinel_publisher);
}
```

v3 Presence Key 使用同一个 Redis Cluster Hash Slot，保证多 Key 路由更新仍然原子。
用户路由 Key 包含连接体系的 UTF-8 字节长度，保证 `("a:b", "c")` 与
`("a", "b:c")` 等组合保持独立。Session 索引替代了跨节点 `SCAN`；这个方案优先
保证正确性和故障转移，不会把 Presence 数据分散到多个 Slot。

v3 命名空间不读取或迁移 v2 Key。升级时须先停止全部旧节点，再统一启动新节点并
让客户端重连；v2 和 v3 节点不能混跑。旧 v2 Redis 数据不会被自动删除。

### 节点标识与租约

每次调用 `RustWingConfig::default()` 都会生成一个 `node-<UUID v7>` 标识。
需要稳定且易读的值时，可以通过 `with_node_id(...)` 显式设置；也可以使用
`RustWingConfig::from_env()`，让 `RUST_WING_NODE_ID` 覆盖自动生成值：

`let config = RustWingConfig::from_env();`

推荐取值：

| 环境 | 推荐 `node_id` |
| --- | --- |
| Kubernetes | Pod Name，例如 `rust-wing-ws-0` 或 Deployment 生成的 Pod 名。 |
| Docker Compose | 容器 hostname 或容器名。 |
| 裸机部署 | `hostname-port`，避免同一机器多实例冲突。 |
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

## 停机与传输清理

服务优雅关闭时调用 `shutdown().await`，用于等待进行中的接入、注销本地会话并
释放节点租约。关闭过程中尚未完成的接入会回滚并返回未就绪错误：

`let closed = wing.shutdown().await?;`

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
并且不会报告关闭成功。需要确认外部路由已清理时，应显式调用 `shutdown()`；
句柄的 Drop 不提供异步清理完成保证。

### 待清理路由与维护任务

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

### 消费统计与扫描开销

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
