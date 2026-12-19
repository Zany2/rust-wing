# 集群路由与故障恢复 / Cluster routing and recovery

[房间接口](./rooms.md) · [摘流与停机](./deployment.md) · [指标与追踪](./observability.md)

## 节点恢复时会发生什么

1. 节点默认每 10 秒续约一次，周期为节点租约 TTL 的三分之一。续约失败、租约过期或托管订阅器断开时，运行中的节点会拒绝新接入。已有连接不因一次网络错误被批量关闭。
2. 重新取得租约或从租约故障恢复时，节点会在确认租约健康前核对本地已接入的会话。若只有订阅连接中断，订阅恢复后会安排下一轮续约时核对，期间订阅就绪不代表核对已完成。
3. 内置存储核对节点、运行实例和精确会话标识。Redis 每批同时读取租约和最多 256 个会话键。核对不会延长路由 TTL，也不会重新创建丢失的路由。未完成整个查询时不据此删除会话，后续续约会重试。
4. 已确认过期或被替换的本地会话按 `DisconnectCause::Replaced` 关闭并清理房间。查询开始后新接入的会话不在清理范围内。Redis 会话键靠 TTL 过期，扫描时清理没有对应键的会话索引。
5. 连接迁移时，应用负责重新认证并授权新会话加入房间。集群房间在各节点投递前独立核对成员和路由归属。一般的本地发送、查询接口仍然只看本地状态。

Redis Pub/Sub 断线期间的消息不会自动补发。发布超时也可能意味着消息已发出但响应丢失。
应用需要根据业务消息标识处理重试和去重。若切主时新主缺失尚未复制的路由，客户端可能需要重新连接。

## Redis 连接与探测

- Redis 订阅建立和确认共用 10 秒超时。连接建立后每轮等待 5 秒，再发送 `PING`。Sentinel 部署还会重新解析主节点地址。整轮探测超时为 5 秒，实际发现时间也受消息处理和任务调度影响。
- 探测失败、订阅流结束或主节点地址变化时进入退避重连，初始等待 100 毫秒，最长 5 秒。订阅成功后重置退避。停止信号可打断重连等待和订阅建立。
- Sentinel 命令连接按需刷新主节点地址，缓存检查间隔为 5 秒。单条命令收到明确的 `READONLY` 拒绝后会刷新并重试一次。I/O 错误或批量命令失败时不自动重放。运行时需要能持续访问 Sentinel，Redis 订阅账号需要有 `PING` 权限。
- 房间投递复用广播的节点查询。Redis 需要扫描会话索引，成本随全局路由数增长。每个候选节点还要读取本地匹配成员的路由。请结合实际规模评估高频房间消息的成本。

## 升级与自定义适配器

- 先升级所有接收节点，再启用跨节点房间发送。旧版不能解码新增的 `ClusterTarget::Rooms`，下游穷举匹配需添加对应分支。原有单机房间接口保持本地语义。
- 自管订阅使用 `handle_cluster_envelope_async`。集群模式的同步入口会拒绝房间信封。托管 Redis、NATS、Kafka 订阅已使用异步入口。
- 自定义 `PresenceStore` 或 `PresenceStoreAdapter` 可覆盖 `live_session_ids_for_instance`。兼容默认实现通过 `list_all_routes` 按节点和会话过滤，依赖后端只返回存活路由。需要实例级校验时请在实现中同时检查租约和路由归属。查询失败应返回错误，返回空集合表示已确认没有存活目标。

Upgrade all receivers before enabling cluster room sends. Exhaustive matches need a
`ClusterTarget::Rooms` arm. Use `handle_cluster_envelope_async` for custom subscribers.
Built-in stores check instance ownership without renewing routes. Custom stores should
override `live_session_ids_for_instance` to verify the lease and exact session IDs.
A failed lookup must return an error. An empty set confirms that all candidates are absent.
Redis Pub/Sub does not replay missed messages. A new session must rejoin after authorization.

## 恢复观测与待执行验证

| 观测点 | 记录内容 |
| --- | --- |
| `node_lease_failed`、`node_lease_recovered` | 首次续约失败及恢复，`recovery_ms` 从首次发现失败算起 |
| `routes_reconciled` | 有候选会话时的核对数 `checked` 和移除数 `removed` |
| `redis_subscriber_recovered` | 从发现断开至确认订阅的 `recovery_ms` 和重连次数 `attempts` |
| `subscriber_stats()` | 重连、消费失败、解码失败和本地投递失败累计值 |
| `DeliveryReport`、`PartialDelivery` | 成功入队或注销的本地会话、远端发布结果和部分进度 |

以下[集成场景](../rust-wing-adapter/tests/broker_lifecycle.rs)默认跳过。运行时使用专用测试环境，保留输出用于记录恢复时间和失败次数。

**单节点断网与成员迁移**。设置 `RUST_WING_TEST_REDIS_URL` 指向独立的明文 TCP Redis。测试仅断开自己代理的连接，等待旧节点租约失效，在另一节点接管客户端后恢复网络，检查旧会话清理、多房间去重和节点退出。

```sh
cargo test --locked -p rust-wing-adapter --features redis --test broker_lifecycle redis_room_migration_after_network_loss -- --ignored --nocapture
```

**Sentinel 切主**。设置 `RUST_WING_TEST_SENTINEL_URL` 和 `RUST_WING_TEST_SENTINEL_SERVICE`。使用有同步副本、数据节点无需密码的专用测试部署。看到提示后由环境管理者切主，保持 Sentinel 可访问。测试只观察主节点变化，等待重新订阅，再用不同标记探测房间投递，记录观察到切主后到收到消息的时间。总超时为 180 秒。

```sh
cargo test --locked -p rust-wing-adapter --features redis --test broker_lifecycle redis_sentinel_recovers_after_promotion -- --ignored --nocapture
```
