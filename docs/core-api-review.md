# RustWing 0.1.x 核心与公共 API 审查

[中文路线图](../ROADMAP_zh.md) · [English roadmap](../ROADMAP.md) · [架构图](./source-architecture.md)

**基线** `d2f691b`（0.0.1），Windows，Rust 1.94.0。本文记录审查时的行为。修复进度见路线图。

**Summary.** The second review confirmed the admission race, rejected remote close frames,
stale manual reaping decisions, and duration overflows. It also found that an idle session
can lose its route before the first liveness probe under the default cluster settings.
The review covers the core manager and its Axum and adapter interfaces. No runtime changes
were made. Live brokers and load tests are outside this review.

## 已复现的问题

| 优先级 | 已复现的问题 | 影响 |
| --- | --- | --- |
| 高 | 1. 接入未完成时被广播移除 | 接入成功却拿到关闭的会话，还可能留下无主路由 |
| 高 | 2. 远端断开原因超长 | 发起端移除路由，接收端拒绝关闭 |
| 高 | 3. 手动回收使用过期快照 | 仍有活动的客户端被断开 |
| 中 | 4. 路由与停机时间加法溢出 | 极端参数触发 panic，路由写锁可能中毒 |
| 高 | 5. 空闲会话路由在首次探测前过期 | 默认内存集群中，只响应 Ping 的连接即使立即回复也会被关闭 |

以下回归场景可复用 [core 集成测试](../rust-wing-core/tests/core.rs) 中的
`SharedPresenceStore` 和 `RecordingPublisher`。前两项使用内存路由和可控发布器，
无需启动外部服务。优先级按触发条件和影响评估。

### 1. 接入尚未完成，会话已经可以接收广播

[接入流程](../rust-wing-core/src/manager.rs#L266)先写入本地索引，再等待集群路由仲裁。
[异步批量投递](../rust-wing-core/src/manager/delivery.rs#L268)在队列满时可以直接移除该会话。
接入尾部检查了运行时状态，未确认当前会话仍在索引且可用。

1. 关闭后台维护，将写队列容量设为 1。设置 `block_claim`，启动 `accept_user` 并等待 `claim_started`。
2. 连续调用两次 `broadcast_all`，第一次报告本地入队 1，第二次报告 0。此时删除路由的操作早于路由写入。
3. 放行 `claim_release`。实测 `accept_user` 返回 `Ok`，会话已经关闭。先收到 `Disconnected`，再收到 `Connected`。
   本地连接数为 0，集群路由数为 1，待清理数为 0。

复检将 `broadcast_all` 换成 `send_to_user`，结果相同。改用 `block_after_claim` 暂停在路由写入后，
两种投递仍会出现相同的事件倒序和已关闭会话，但此时删除发生在写入之后，没有残留路由。

**回归验收** 将待接入会话与已接入会话的投递时点区分开。接入失败或被移除时，
不得再报告接入成功，晚到的路由写入必须清理。对用户投递、广播、取消接入都验证事件顺序和路由归属。
避免只在发出事件前补一次无锁查询，查询与移除仍可能交错。

### 2. 直接断开和发送 Close 帧的校验不一致

[直接断开](../rust-wing-core/src/manager/disconnect.rs#L106)将原始原因
[封装发布](../rust-wing-core/src/manager/disconnect.rs#L415)，发布成功后删除路由。
[接收端](../rust-wing-core/src/manager/delivery.rs#L363)执行[帧校验](../rust-wing-core/src/protocol.rs#L162)，
要求原因是合法 UTF-8，且不超过 123 字节。本地 [Session::close](../rust-wing-core/src/session.rs#L268) 会修复编码并截断。

复现时让 A、B 共享路由存储，B 接入一个会话。A 对该会话执行
`disconnect_session(id, "X".repeat(124))`，报告 `remote_nodes = 1`。
把捕获的信封交给 B 的 `handle_cluster_envelope_async` 后得到 `InvalidFrame`。
此时路由已删除，B 上的会话仍处于打开状态。B 下一次调用 `touch` 发现路由丢失才关闭会话。
HTTP 和外部消息断开入口也调用核心断开方法。

复检对照了 123 / 124 字节、41 / 42 个“好”字和非法 UTF-8。123 字节的两组均正常断开。
对不合法的原因，`send_to_session` 发送 Close 帧会在本地拒绝并保留路由，直接断开则会先发布并删除路由。

**自动替换也受影响。** 两节点均将 `max_message_bytes` 设为 16，先后用相同用户和客户端接入。
框架为旧会话生成的[替换原因](../rust-wing-core/src/manager/disconnect.rs#L246)有 30 字节，
接收端返回 `MessageTooLarge`。新会话已取得路由，旧会话仍然打开，直到下次续期才关闭。

**回归验收** 在改变本地会话或发布前统一处理断开原因。建议对可返回错误的入口沿用帧校验，
拒绝无效输入并保持会话与路由不变。覆盖 123 / 124 字节、多字节字符、非法 UTF-8 和较小的
`max_message_bytes`，同时检查按用户、客户端、会话和广播断开的行为。框架内部生成的替换帧也应满足接收端限制。
这项修复只解决发送前可识别的无效帧，远端发布成功仍不保证客户端已断开。

### 3. 手动回收可能关闭刚恢复活跃的会话

[reap_inactive_sessions](../rust-wing-core/src/manager/maintenance.rs#L133)一次性筛出超时会话，
随后逐个异步注销，返回的是初始候选数。[后台维护](../rust-wing-core/src/manager/maintenance.rs#L212)
在探测超时的分支会再次检查活跃状态，探测入队失败的分支不做这项检查。本次复现针对手动回收。

复现时关闭后台维护，让两个会话均超时。设置 `remove_failures = 1`，启动手动回收。
首次路由删除失败并等待重试时，对尚未关闭的会话执行 `touch`。实测回收数为 2，
第二条会话关闭时距最近活动时间仍小于超时阈值。

**回归验收** 注销前重新确认同一会话仍存在且仍超时，只统计本次实际移除的会话。
本场景应返回 1，已活跃会话保留且可继续收发。并发注销同一会话时不得重复计数。

### 4. 超出时钟范围的时长会触发 panic

- 将 `cluster.route_ttl` 设为 `Duration::MAX`，使用 `with_cluster_checked` 和
  `MemoryPresenceStore` 可完成启动。首次接入在[内存路由写入](../rust-wing-core/src/cluster/memory.rs#L422)
  的 `now + ttl` 发生溢出。[配置校验](../rust-wing-core/src/config.rs#L326)未排除这种值。
  [MemoryPresenceAdapter](../rust-wing-adapter/src/memory.rs#L420) 也能复现。两套实现均在持有路由写锁时
  panic，之后同一存储上的 `list_all_cluster_routes()` 返回错误，影响其他用户的路由查询。
- [shutdown_with_timeout](../rust-wing-core/src/manager.rs#L362) 传入 `Duration::MAX` 时，
  计算截止时间也会溢出。复检确认此时仍可正常执行 `shutdown()`。以上 panic 均在独立 Tokio 任务中捕获。

**回归验收** 参考[节点租约](../rust-wing-core/src/manager/presence.rs#L103)使用可检查的时间加法。
在修改路由或进入停机流程前返回可处理的错误。测试覆盖内存存储的注册、仲裁、续期和直接调用，
并确认无效停机参数不会妨碍随后正常停机。

### 5. 空闲会话的路由可能早于首次存活探测失效

默认路由 TTL 和失活阈值都是 90 秒。[维护任务](../rust-wing-core/src/manager/maintenance.rs#L155)
等会话达到失活阈值才发 Ping。[Axum 收到 Pong](../rust-wing-axum/src/websocket.rs#L560) 后调用
`touch`，此时[内存存储](../rust-wing-core/src/cluster/memory.rs#L457)会拒绝续期已过期的路由。
管理器收到 `RouteRefresh::Lost` 后[按替换处理](../rust-wing-core/src/manager/presence.rs#L189)，
即使 `touch` 返回 `Ok(())`，会话也已关闭。

复检使用 `MemoryPresenceStore` 和真实计时，在核心出站队列收到首个 Ping 后立即调用 `touch` 模拟 Pong。
两个管理器均保持就绪。对照结果如下。

| 客户端行为 | 路由 TTL | 观察结果 |
| --- | --- | --- |
| 仅响应服务端探测 | 默认 90 秒 | 约 90.06 秒时路由已失效，响应探测后会话关闭 |
| 仅响应服务端探测 | 180 秒 | 约 90.06 秒时路由有效，响应探测后保持连接 |
| 每 30 秒主动心跳 | 默认 90 秒 | 连续三次心跳后保持连接 |

这项测试未经过真实网络。180 秒仅用于对照，扫描周期、批次限制和响应耗时都会影响所需余量。
依赖默认配置时，客户端应在路由到期前定期发心跳。

**回归验收** 对仍归当前实例所有的空闲会话，首次探测和及时响应应有足够的续期时间。
同时保留对已被替换或已过期路由的隔离，禁止通过迟到的 Pong 重建路由。

<details>
<summary>短时复现用例</summary>

将以下用例放入 `rust-wing-core/tests/idle_probe.rs`，运行
`cargo test --locked -p rust-wing-core --test idle_probe`。此处断言描述当前异常行为。
该用例没有在响应 Ping 前查询路由，排除了查询触发过期清理的影响。

```rust
use rust_wing_core::{Cluster, FrameKind, MemoryPresenceStore, RustWing, RustWingConfig};
use rust_wing_core::cluster::NoopPublisher;
use std::time::Duration;

#[tokio::test]
async fn idle_probe() {
    let ms = Duration::from_millis;
    let config = RustWingConfig::default()
        .with_cluster_enabled(true)
        .with_heartbeat_interval(ms(30))
        .with_heartbeat_timeout(ms(90))
        .with_maintenance_interval(ms(15))
        .with_cluster_route_ttl(ms(90));
    let cluster = Cluster::new(MemoryPresenceStore::new(), NoopPublisher);
    let wing = RustWing::with_cluster_checked(config, Some(cluster)).await.unwrap();
    let mut peer = wing.accept_user("idle").await.unwrap();
    let ping = tokio::time::timeout(ms(1500), peer.outbound.recv()).await.unwrap().unwrap();
    assert_eq!(ping.kind, FrameKind::Ping);
    wing.touch(&peer.session).await.unwrap();
    assert!(peer.session.is_closed());
    wing.shutdown().await.unwrap();
}
```

</details>

## 公共 API 使用边界

下列行为有兼容性影响，建议先明确调用约定，再决定是否改变行为。

| 入口 | 实际行为 | 接入建议 |
| --- | --- | --- |
| [构造方法](../rust-wing-core/src/manager.rs#L168) | `new` 会归一化配置，跳过完整校验。`from_config` 和 `with_cluster_checked` 先归一化再校验。部分零值会恢复默认值 | 应用要求严格拒绝原始配置时，先调用 `validate()`。单机使用 `from_config`，集群注入依赖或使用适配器托管运行时 |
| [维护任务](../rust-wing-core/src/manager/maintenance.rs#L27) | 在 Tokio 运行时外调用 `new`，实测 `is_ready()` 为真，维护已启用但未运行。进入运行时接入会话也不会补启动 | 在 Tokio 运行时内构造。依赖自动回收时，同时检查 `health().maintenance_running` |
| [会话关闭](../rust-wing-core/src/session.rs#L268) | 直接 `close` 释放连接槽位，未同步移除索引。关闭维护、连接上限为 1 时，先关闭 A 再接入 B，[connection_count](../rust-wing-core/src/manager/query.rs#L62) 实测为 2，其中一个已关闭 | 自管传输退出时调用 `unregister_with_cause`。托管传输由退出守卫完成清理 |
| [精确投递](../rust-wing-core/src/manager/delivery.rs#L137) | 本地队列满导致移除、随后再次向已移除会话发送，两次均返回全零的 `Ok(DeliveryReport)` | 不要据此断言用户离线。结合断开事件及队列满计数判断原因 |
| [统计快照](../rust-wing-core/src/manager/stats.rs#L104) | 轻量快照在启用集群时以 1 和本地连接数填充节点数与路由数 | 需要查询集群存储时用 `detailed_stats_snapshot().await`，处理后端错误 |

### 默认配置与资源预算

默认策略是 `UniqueClient`。心跳建议间隔 30 秒，失活阈值 90 秒，维护间隔 15 秒，
探测超时 10 秒。维护按批次扫描，失活阈值不能直接当作实际断开时间。
默认路由 TTL 为 90 秒，节点租约为 30 秒。自定义存储应实现
[实例归属校验](../rust-wing-core/src/cluster/contract.rs)，兼容默认实现会忽略 `instance_id`。

[默认资源限制](../rust-wing-core/src/config/limits.rs)为 10,000 个连接槽位、128 个并发接入。
单条消息上限 64 KiB，每会话队列预算 4 MiB，默认可排队 64 帧。每连接入站默认每秒
120 条、1 MiB。上述值用于限制资源，容量结论需按[压测方案](./performance.md)另行验证。

### 部分投递失败的处理示例

[DeliveryReport::delivered](../rust-wing-core/src/manager.rs#L156) 将本地会话数和远端发布成功的节点数相加。
例如本地入队 3 个会话，远端发布 2 个节点，结果为 5，无法据此推导客户端收件数。
[Axum 返回值](../rust-wing-axum/src/send_api/handlers.rs#L387)使用同一口径。
[外部消息消费统计](../rust-wing-adapter/src/messaging/deliver.rs#L42)还要求远端失败数为零才记录成功。

```rust
use rust_wing_core::{DeliveryReport, OutboundFrame, RustWing, RustWingError};

async fn send_notice(wing: &RustWing) -> rust_wing_core::Result<DeliveryReport> {
    let result = wing.send_to_user("alice", OutboundFrame::text("notice")).await;
    match &result {
        Err(RustWingError::PartialDelivery { report, source }) => {
            eprintln!("本地已入队 {} 个会话，后续路由失败：{source}", report.local_sessions);
        }
        Ok(report) if report.remote_failures > 0 => {
            eprintln!("远端发布失败 {} 个节点", report.remote_failures);
        }
        Ok(report) if report.delivered() == 0 => {
            eprintln!("本次没有成功入队或发布的目标");
        }
        _ => {}
    }
    result
}
```

普通消息可能在本地入队后才发现远端路由查询失败，此时 `PartialDelivery` 保留已完成的进度和原始错误。
即使 `remote_failures == 0`，也可能尚未尝试发布。目标已查明但部分发布失败时，检查
`Ok(report)` 里的 `remote_failures`。示例保留原结果交给上层处理，避免整批重发导致本地重复收件。
需要重试时，应由业务层记录消息 ID 并去重。

## 验证范围

- `cargo test --workspace --locked --quiet` 通过，默认特性共 253 个测试。
- `cargo check --workspace --all-features --all-targets --locked --quiet` 通过。
- `cargo fmt --all -- --check` 和 `cargo doc --workspace --all-features --no-deps --locked --quiet` 通过。
- 复检时连续三轮运行 8 个核心专项用例和 1 个短时探测用例。另做了默认时长对照实验及内存适配器验证。
  投递示例覆盖零目标、本地成功、本地成功后查路由失败以及远端发布失败。临时测试文件已移除，
  后续修复应按各项验收条件添加回归测试。
- 未运行真实 Redis、NATS、Kafka 服务、非 Windows 原生 Kafka 路径或容量压测。
