# RustWing 变更记录 / Changelog

## 未发布 / Unreleased

当前工作区为 `0.0.1`。以下内容按源码变化汇总。发布前的检查项和兼容策略见[发布指南](./docs/release.md)。

### 升级注意事项 / Upgrade notes

- 下游穷举匹配 `ClusterTarget` 时需添加 `Rooms` 分支。自管订阅使用
  `handle_cluster_envelope_async`，升级全部接收节点后再发送跨节点房间消息。
- 自定义在线存储可实现 `live_session_ids_for_instance` 核对实例归属。
  默认实现依赖后端返回有效路由，详见[恢复说明](./docs/cluster-recovery.md)。
- Redis v2 和 v3 键空间不能混跑。切换时停止旧节点，让客户端重新连接和入房。

### 新增 / Added

- [会话房间](./docs/rooms.md)、跨节点房间并集投递、排除会话和分组投递示例。
- Redis 订阅探测、Sentinel 主节点重新发现及恢复后的路由核对。
- `MessageId` 与[应用层确认和有限补发示例](./docs/reliable-delivery.md)。
- Axum 和 [Warp 示例](./docs/warp.md)共用核心心跳入口 `try_handle_heartbeat_text`。
- 三个库的包内文档、协议样本、适配器组合编译及发布包检查。

### 修复 / Fixed

- 修复会话接入与投递竞态、远端断开和替换、回收误断、时间溢出及心跳与路由有效期协调问题。
  详见[核心审查](./docs/core-api-review.md)和[历史容量报告](./docs/performance.md)。
- 给工作区内的核心库依赖补充注册表版本约束，使 Axum 和适配器可随核心库一起打包。
