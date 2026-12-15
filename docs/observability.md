# 线上可观测性 / Operational observability

RustWing 提供受保护的 Prometheus 文本指标和标准 `tracing` 事件。框架负责采集与发出
事件；应用负责选择日志 subscriber、输出格式、采集后端和告警阈值。库不会安装全局
subscriber，也不会启动独立的监控线程或指标注册表。

RustWing exposes guarded Prometheus text metrics and structured `tracing` events.
The application owns subscriber configuration, log transport, and alert thresholds.
The library does not install a global subscriber or monitoring service.

## 指标接口 / Metrics endpoint

`send_api_router`、`send_api_router_unprotected` 和 `send_api_router_with_state` 都新增
`GET /metrics`。它沿用发送／诊断接口的保护器，认证在读取统计之前执行。使用示例
应用时，设置 `RUST_WING_SEND_API_KEY` 后，采集器必须提供匹配的 `x-api-key`。
未设置 key 的示例接口用于可信本地开发。已有 `/metrics` 路由的应用须避免重复挂载，
例如将 RustWing router 挂载到独立的路径前缀，并相应调整采集路径。

```sh
curl -H "x-api-key: YOUR_CONFIGURED_KEY" http://127.0.0.1:3000/metrics
```

成功采集返回 HTTP 200 和 `text/plain; version=0.0.4; charset=utf-8`。运行时降级、
摘流或停止后，只要 HTTP 服务仍可响应，指标接口仍返回 200，并在指标内表达状态；
不要用采集状态码判断业务接入就绪。缺失／错误 API key 继续返回 401／403，
`/health/ready` 仍用于入口就绪探测。

采集只调用本地 `stats_snapshot()` 和缓存健康状态，不查询 Presence、消息组件或
集群路由列表。用户数改用跨连接体系的本地会话引用索引，读取不再遍历全部会话。
该索引占用 `O(U)` 额外内存，`U` 是本地去重用户数。统计快照不是所有字段的原子事务
快照，并发接入或关闭时短暂的字段差异是正常的。自定义保护器自身的行为由应用决定。

所有名称以 `rust_wing_` 开头。现有 `StatsSnapshot` 的本地数值字段按同名导出：

| 类型 / Type | 代表指标 / Examples | 含义 / Meaning |
| --- | --- | --- |
| Gauge | `local_connections`、`local_users`、`active_transports` | 活跃会话、跨体系去重用户、尚未完全释放的传输任务。 |
| Gauge | `pending_presence_cleanup` | 等待确认删除的精确路由数。 |
| Counter | `inbound_frames_accepted_total`、`inbound_frames_rejected_total`、`inbound_rate_limited_total` | 入站预算接受、拒绝及拒绝中的限流子集。 |
| Counter | `outbound_frames_enqueued_total`、`outbound_frames_failed_total` | 本地出站队列接受／拒绝次数。 |
| Counter | `outbound_frames_written_total`、`outbound_write_failures_total` | 显式传输写入完成／失败或取消次数。 |
| Counter | `inbound_bytes_accepted_total`、`outbound_bytes_enqueued_total`、`outbound_bytes_written_total` | 不含协议开销的对应负载字节数。 |
| Counter | `cluster_publishes_success_total`、`cluster_publishes_failed_total` | 节点级发布结果；超时可能具有不确定的远端结果。 |
| Counter | `presence_cleanup_retries_total`、`presence_cleanup_failures_total` | 清理调用内启动的重试次数及用尽重试的调用数。 |
| Counter | `maintenance_probes_sent_total`、`maintenance_sessions_reaped_total`、`maintenance_errors_total` | 托管维护探测、回收及失败次数。 |
| Counter | `outbound_queue_full_disconnects_total` | 因队列饱和而断开的去重会话数。 |
| Counter | `disconnected_local_sessions_total`、`disconnected_remote_nodes_total` | 显式断开接口移除的本地会话和通知的远端节点数。 |

健康 Gauge 还包括 `cluster_enabled`、`node_lease_healthy`、`node_subscriber_ready`、
`maintenance_enabled`、`maintenance_running` 和 `runtime_ready`。其中
`rust_wing_runtime_status{state="..."}` 使用六个固定状态：`starting`、`running`、
`degraded`、`draining`、`stopping`、`stopped`，同一快照恰好一个状态为 1。
`runtime_ready` 仅在 `running` 时为 1；维护是否运行独立于就绪策略。

指标不携带 NodeId、UserId、SessionId、payload 或错误文本标签；节点区分交给
Prometheus 的 `instance`／部署标签。`cluster_nodes` 和 `cluster_routes` 是本地快照
中的估计值，因此不导出为集群总量。原有 `/stats` 详细接口仍可能查询后端，
`/stats/local` 与健康接口继续提供 JSON 诊断信息。字节、入队、写入和发布计数均不能
作为客户端 ACK 或业务处理成功数。Counter 在运行实例重建后重置，计算速率应使用
`rate`／`increase`。

All send routers include `GET /metrics` under their existing guard. Successful
scrapes remain HTTP 200 during degradation or shutdown while HTTP still responds.
Read admission readiness from the metrics or `/health/ready`. Scrapes use local
state only; an additional per-user reference index avoids session scans. Snapshots
are not transactional across fields. Labels have fixed cardinality and omit IDs,
payloads, and error text; per-target identity belongs in scrape labels. Counters
describe gateway stages, not client acknowledgements, and reset per runtime.

## 日志接入 / Structured logging

core 和 adapter 通过标准 `tracing` 发出事件。给业务应用添加所需的 subscriber，
例如以下依赖和启动配置；这是应用侧配置，不是框架自动初始化：

```toml
[dependencies]
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
```

```rust
let filter = tracing_subscriber::EnvFilter::try_from_default_env()
    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
tracing_subscriber::fmt()
    .with_env_filter(filter)
    .json()
    .try_init()?;
```

常态可以使用 `RUST_LOG=info,rust_wing_core=warn,rust_wing_adapter=info`。排查时按
具体 target 开启 DEBUG，例如 `rust_wing_core::manager::delivery=debug` 或
`rust_wing_core::manager::presence=debug`。高频会话和成功操作事件位于 DEBUG，
开启后会随业务流量产生相应日志量。

| 级别 / Level | `event` | 结构化上下文 / Context |
| --- | --- | --- |
| DEBUG | `session_connected`、`session_disconnected` | `node_id`、`session_id`，断开时附固定 `cause` 类别。 |
| DEBUG / WARN | `presence_operation_completed` / `presence_operation_failed` | 固定 `operation`、`elapsed_ms`，失败附 `error_kind`。 |
| DEBUG / WARN | `cluster_publish_completed` / `cluster_publish_failed` | 源／目标节点、`elapsed_ms`，失败附 `error_kind`。 |
| WARN | `presence_cleanup_exhausted`、`maintenance_operation_failed` | `session_id`、`error_kind`。 |
| WARN / INFO | `node_lease_failed` / `node_lease_recovered` | `node_id`；连续租约失败只记录首次，恢复时记录一次。 |
| INFO | `node_subscriber_state_changed` | `node_id`、`previous`、`state`；重复的相同状态不重复记录。 |
| WARN | `node_subscriber_ended_unexpectedly` | `node_id`。 |
| INFO | `runtime_draining` | `node_id`；幂等摘流只在真正发生状态切换时记录。 |

日志不自动写入 UserId、ClientId、业务负载、客户端关闭原因或原始后端错误字符串。
节点与会话标识仅作为日志关联字段使用。Presence helper 的完成事件覆盖正常返回及
超时；future 在返回前被取消时没有完成事件。`elapsed_ms` 是操作完成的墙钟耗时，
不是客户端消息延迟，也不是自动聚合的 P95／P99。端到端测量使用
[性能与容量基线](./performance.md)；需要按业务聚合时，在应用的日志／监控后端配置。

Applications install their own `tracing` subscriber. Session events and successful
operations use DEBUG; failures carry fixed error categories and operation elapsed
time. Lease recovery and subscriber state transitions are structured events.
Repeated lease failures and identical subscriber callbacks do not repeatedly log
transitions. Business payloads, user/client identifiers, close reasons, and raw
backend errors are not automatically logged. Cancelled futures may have no completion
event. Operation duration is not end-to-end latency or a precomputed percentile.

## 采集、告警与排障 / Scraping, alerts, and diagnosis

[prometheus.yml](./prometheus.yml) 是单机示例，引用
[rust-wing-alerts.yml](./rust-wing-alerts.yml)。先修改可达目标地址，并把与应用一致的
API key 挂载到指定文件，再使用支持自定义 `http_headers` 的 Prometheus 版本加载。
Prometheus 在容器内运行时，`127.0.0.1` 指向它自身，须按实际网络调整目标。示例不含
真实凭据，也没有替你部署 Prometheus 或发送告警。

调整路径后可执行 `promtool check config` 和 `promtool check rules` 验证配置。告警
示例覆盖采集不可用、运行时降级、持续清理积压和慢消费者断开；阈值和持续时间须按
实际流量调整。当前任务只新增配置文件，没有实际启动采集器。

1. `up=0`：先查 HTTP 可达性、目标路径和 API key，避免把认证失败当作零流量。
2. `runtime_status{state="degraded"}=1`：区分租约不健康和订阅未就绪，结合相应状态日志。
   正常摘流使用 `draining`，不等同于依赖降级。
3. `pending_presence_cleanup>0` 持续：检查清理失败计数和后端恢复；历史 `last_error`
   在恢复后仍可能保留，当前积压和健康状态更能说明是否仍有故障。
4. 队列断开或写入失败增加：查看入站速率、写入速率及业务负载大小，结合慢消费者
   的关联会话日志。计数增加本身不证明所有客户端都受影响。

The sample Prometheus files require a reachable target and an API-key file matching
the application. Validate with your Prometheus version's `promtool` before deployment.
Tune alerts to real traffic. Investigate scrape failures first, then distinguish
lease/subscriber degradation, retained cleanup obligations, and outbound backpressure.
Historical error text can survive recovery; use current gauges to assess active faults.
