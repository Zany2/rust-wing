# RustWing 稳定发布与升级指南 / Release and upgrade guide

[路线图](../ROADMAP_zh.md) · [Roadmap](../ROADMAP.md) · [变更记录](../CHANGELOG.md) · [CI 配置](../.github/workflows/ci.yml)

**当前工作区版本为 `0.0.1`。** 本文定义 1.0 的候选兼容范围和发布条件。版本号、协议版本和 Redis 键空间各自独立。
使用仓库中的新能力时，请让三个库来自同一个源码版本。

**Release status.** Version 1.0 is a target. The workspace is still at `0.0.1`.
Keep the libraries together. Upgrade all receivers before sending room envelopes.
Stop every v2 node before switching Redis presence to v3. Reauthenticate and rejoin rooms after reconnect.
The Windows loopback results below describe earlier measurements. CI configuration alone does not establish runtime support.

## 公共 API 与弃用策略

| 交付物 | 兼容性审查范围 |
| --- | --- |
| [rust-wing-core](../rust-wing-core/src/lib.rs) | 身份与标识、配置、会话和生命周期、路由与房间、协议、投递报告、错误和集群契约 |
| [rust-wing-axum](../rust-wing-axum/src/lib.rs) | WebSocket 升级、鉴权和处理器、发送路由与公开请求和响应类型 |
| [rust-wing-adapter](../rust-wing-adapter/src/lib.rs) | 适配器契约、桥接、外部消息，以及对应特性下的后端配置、运行时和订阅接口 |

- 以正式版本生成的 rustdoc 和源码为准，覆盖公开模块路径、重导出、字段、枚举变体、方法和 trait，以及公开的 Cargo 特性和默认行为。示例应用、私有实现、Rust ABI、日志文本和错误展示字符串不在稳定承诺内。调用方应匹配错误类型。
- `0.0.x` 期间每次升级都应查阅变更记录。Cargo 的 `"0.0.1"` 不会自动选用 `0.0.2`。发布时同步更新工作区版本、内部依赖约束和安装示例。
- 1.x 计划遵循 SemVer。补丁版修复兼容性问题，次版本增加向后兼容的功能。删除或改名、改变参数类型、给可穷举枚举增加变体、给可用字面量构造的结构增加字段、给 trait 增加必需方法等破坏性改动留到下一主版本。
- 1.x 接口退出前先提供替代用法，以 `#[deprecated(since = "...", note = "...")]` 标出版本与迁移方式，在变更记录中给出调用示例，保留原入口至下一主版本。源码兼容和线上协议兼容分别审查。

## 线上格式与投递结果

| 边界 | 当前行为与升级约束 |
| --- | --- |
| [WebSocket v1](../rust-wing-core/tests/compatibility.rs) | `WsMessage` 省略 `version` 时默认为 1，编码 v1 时省略该字段和未设置的可选字段。允许未知对象字段。可解析消息中 `type=heartbeat` 或 `event=client_report` 触发心跳处理。其他版本的心跳在刷新前被拒绝，业务消息版本交由应用处理。 |
| 心跳响应 | `heartbeat_ack` 保留请求中的 `request_id`、`trace_id`、`seq` 和顶层 `client_time`。记录客户端时间时优先采用有效的 `data.client_time`，其次才用顶层值。 |
| [Axum HTTP](../rust-wing-axum/src/send_api/handlers.rs) | 成功报告包括 `delivered`、`local_sessions`、`remote_nodes` 和 `remote_failures`。前者等于本地会话数加成功发布的远端节点数。检查远端失败数。收到 `partial_delivery` 时读取 `report`，避免盲目重发整批消息。 |
| [节点信封](../rust-wing-core/src/cluster/types.rs) | `ClusterEnvelope` 保持目标枚举的外部标签、`frame_kind` 和字节数组 `payload`。缺少 `disconnect_cause` 仍可读取。旧接收者无法识别 `Rooms`。 |
| [外部消息](../rust-wing-adapter/tests/messaging.rs) | `ExternalMessage` 使用 `target.type` 和 `payload.kind`、`payload.data`。二进制编码为字节数组。与节点信封分开使用独立的主题或通道。 |
| Redis 路由 | v3 在同一哈希槽中维护路由，保证多键更新原子性。v2 数据不会自动迁移或删除。 |

修改线上格式时，先验证新读端能够读取旧样本，再确认旧读端能否接受新写端的输出。
不能兼容时，应先部署支持新格式的接收者，或隔离通道后整体切换。
本地入队和远端发布都无法确认客户端已处理业务。持久化、补发和去重见[应用层确认方案](./reliable-delivery.md)。

## 平台与适配器组合

[CI](../.github/workflows/ci.yml) 面向 Linux 和 Windows 的 stable Rust，使用 Edition 2024。
下表说明实现范围和验证目标。具体通过情况以候选提交的 CI 记录为准，尚未承诺最低 Rust 版本或 macOS 支持。

| 接入方式或 adapter 特性 | Linux | Windows | 约束 |
| --- | --- | --- | --- |
| 核心、内存、Axum 0.8 | 默认 | 默认 | 内存状态限进程内，应用负责[认证和授权](./authentication.md) |
| [Warp 0.4](./warp.md) | 示例 | 示例 | 仅 `rust-wing-example` 的 `warp` 特性 |
| `redis` | 可用 | 可用 | 单节点、Cluster 或 Sentinel，提供在线路由与 Redis Pub/Sub |
| `nats`、`redis,nats` | 可用 | 可用 | 单独使用支持消息组件接入，托管集群需组合 Redis |
| `kafka`、`redis,kafka` | 原生客户端 | 仅不可用接口 | Windows 后端操作返回 `BackendUnavailable`，托管集群需组合 Redis |

同时编入多个传输时，每个托管运行时选择一种节点传输。Linux 外部服务任务配置 Redis 7.4.2、
NATS 2.10.26 和 Kafka 3.9.1。单节点 Redis 任务不覆盖 Cluster 节点故障或 Sentinel 切主。

## 部署、迁移与回滚

1. 记录当前版本、命名空间、节点标识、传输主题和消费者组。确认每个运行实例使用独立的节点标识。检查入口超时、心跳、队列预算与[健康探测](./deployment.md)。
2. 核对下游对 `RuntimeStatus::Draining` 和 `ClusterTarget::Rooms` 的穷举匹配。自管订阅改用 `handle_cluster_envelope_async`。自定义存储应核实实例租约及精确会话归属，查询失败须返回错误。
3. 同为 Redis v3 且原消息兼容时，逐节点调用 `start_draining()`，等待就绪探测摘流，再调用托管运行时的 `shutdown()`。确认替换节点租约、订阅和就绪状态后推进。全部接收者升级后再启用[跨节点房间](./rooms.md)。
4. 从 Redis v2 切换到 v3 时安排停机窗口。先暂停生产、摘流并停止所有旧节点，再整体启动新节点。客户端退避重连，重新认证并经授权加入房间。禁止跨键空间混跑。
5. 回滚前先停止生成新格式，确认队列和持久化主题中待处理的消息已消费或隔离，避免旧程序读取新格式。跨键空间回滚也需整体切换，并核对旧租约和残留路由。已摘流进程需重新启动才能接入新连接。

通过[指标与追踪](./observability.md)检查订阅重连、租约恢复、路由清理和部分投递失败。
订阅恢复后可能要等下一次续约才完成归属核对。Redis Pub/Sub 断线期间没有自动补发，
切主可能丢失尚未复制的路由。发布超时也可能已产生投递，详见[故障恢复与演练](./cluster-recovery.md)。

## 容量证据与待验证项

[第一阶段报告](./performance.md)和 [36 次原始记录](./capacity-baseline.csv)来自 Windows 11、
Rust 1.94.0 的同机回环实验，累计建连 144,900 次。1 万并发档每组取 3 次结果的中位数，
回显 P99 为 253.19 ms，广播 P99 为 293.24 ms，空闲 3 秒结束时服务端 RSS 为 1,387.7 MiB。
空闲窗口未覆盖默认心跳周期。数据仅用于比较同条件实验，不能据此推算生产容量、集群性能或服务等级。

## 发布前清单

- [ ] 确认 [Cargo 授权声明](../Cargo.toml) 的 `MIT OR Apache-2.0` 与仓库仅有的 [Apache 2.0 文本](../LICENSE) 如何统一，复核各包内的授权文件。
- [ ] 核对三库版本与内部依赖、特性、公开 API 差异、安装示例和变更记录，确认依赖撤回警告已处理。
- [ ] 在候选提交上完成两平台默认与全特性测试、文档示例、协议样本、房间并发与迁移、ACK 重试和两个 Web 框架的回归验证。
- [ ] 在隔离环境完成外部服务、Redis Cluster 和 Sentinel 故障演练，记录恢复时延、失效路由和投递结果。补充长期负载结果并单独评估 10 万连接实验条件。
- [ ] 从干净工作区构建文档并校验发布包。确认版本和授权后，发布顺序为 core 在先，待仓库索引可解析后再发布 adapter 和 axum。示例 crate 保持不发布。

从仓库根目录执行以下命令。最后两步配套使用。脚本将三个发布包解到独立工作区，仅将核心库依赖指向解包后的版本，再离线编译全部特性和目标。此流程绕开 Cargo 离线联合校验时临时索引可能出现的 `no hash listed` 错误。需已缓存依赖，并安装 PowerShell 7 与 tar。

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features --locked
cargo doc --workspace --exclude rust-wing-example --all-features --locked --no-deps
cargo package --workspace --exclude rust-wing-example --locked --no-verify
pwsh -File .github/scripts/check-packages.ps1
```
