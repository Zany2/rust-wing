# RustWing 路线图

[English](./ROADMAP.md) | 简体中文 · [返回 README](./README_zh.md)

**当前版本为 `0.0.1`，第六阶段聚焦稳定发布准备。**
下列版本号用于安排开发顺序，具体范围可根据测试结果和用户反馈调整，暂无发布日期承诺。

## 项目边界

RustWing 管理 WebSocket 连接、会话和消息路由。应用可以单独使用核心库，按需接入
Axum 和分布式适配器。各模块的职责见[源码架构图](./docs/source-architecture.md)。

应用负责账户管理、身份认证、业务授权和数据持久化。聊天记录、好友关系等业务模型
由应用定义。即使启用集群，消息成功进入本地队列或发布到远端节点，也不能证明客户端已收到消息。

## 当前进度

已勾选的能力在仓库中已有实现。下方各阶段的未勾选项表示仍需完成的工作。

- [x] 按连接体系隔离会话，支持用户唯一、客户端唯一和多会话策略。
- [x] 按用户、客户端或会话投递，支持体系内广播和跨体系广播。
- [x] 按会话管理本地房间，支持多房间去重、排除指定会话和临时批量投递。
- [x] 提供心跳探测、失活回收、有界写队列、背压和资源限制。
- [x] 提供 Axum [鉴权接入](./docs/authentication.md)、业务消息处理和 HTTP 推送接口。
- [x] 支持 Redis 在线路由存储，节点间传输可选 Redis、NATS 或 Kafka（仅非 Windows）。
- [x] 提供[指标与追踪](./docs/observability.md)、就绪检查、[摘流与优雅停机](./docs/deployment.md)。
- [x] 提供单机容量测试工具，并在 [CI](./.github/workflows/ci.yml) 中加入 WebSocket 和外部服务集成测试。

## 阶段 1 · 0.1.x · 核心稳定性与容量验证

- [x] 完成[核心与公共 API 审查](./docs/core-api-review.md)，核对配置默认值和错误语义，补充部分投递失败的处理示例。
- [x] 修复接入与投递竞态、远端断开及替换帧校验、手动回收误断和时间溢出问题，补充[回归测试](./rust-wing-core/tests/core.rs)。
- [x] 协调集群路由有效期与存活探测时机，验证及时响应首次 Ping 的空闲会话能保持在线。
- [x] 在 Windows 本机从 100 连接逐级测到 1 万连接，发布回显、广播和空闲场景的[复现步骤](./docs/performance.md)及 [36 次实测明细](./docs/capacity-baseline.csv)。
- [x] 用[核心负载测试](./rust-wing-core/tests/load.rs)验证慢消费者隔离、并发重连和五分钟持续收发后的会话、队列及路由释放。
- [ ] 在负载机和系统资源允许时，单独评估 10 万连接，记录实际建连数、延迟、内存和瓶颈。
- [ ] 长时间运行真实 WebSocket 负载，持续观察内存变化与断开后的资源释放。

1 万和 10 万是实验规模。判断部署容量时，还需结合测试环境、消息负载和可接受的延迟。

## 阶段 2 · 0.2.x · 房间与分组投递

- [x] 定义[按会话加入、退出、断开清理与连接体系隔离规则](./docs/rooms.md)。
- [x] 实现单机房间查询、单房间投递、多房间去重与指定会话排除。
- [x] 用[示例](./rust-wing-example/examples/rooms.rs)展示频道和精确主题复用房间，临时用户组与会话组复用本地投递。
- [ ] 验证多端在线、重复加入、跨体系隔离、批量去重、并发退房和断开清理。

## 阶段 3 · 0.3.x · 集群路由与故障恢复

- [x] 实现[跨节点房间投递](./docs/rooms.md)、按会话去重和指定会话排除，提供[双节点示例](./rust-wing-example/examples/cluster_rooms.rs)。
- [x] 实现 [Redis 订阅探测、Sentinel 主节点重新发现与恢复后的路由归属核对](./docs/cluster-recovery.md)。
- [x] 在[订阅恢复测试](./rust-wing-adapter/tests/broker_lifecycle.rs)中增加 Redis 切主和网络中断场景。
- [ ] 验证故障恢复后的节点租约、过期路由清理和跨节点会话替换，记录恢复时间及投递失败情况。
- [ ] 实测跨节点房间的成员变更、会话迁移和节点退出时的投递行为。

## 阶段 4 · 0.4.x · 可靠消息方案评估

- [x] 说明[本地入队、远端发布、客户端接收和业务处理完成](./docs/reliable-delivery.md)的确认范围与应用职责。
- [x] 提供 `MessageId` 和[部分失败与断线重连示例](./rust-wing-example/examples/reliable_delivery.rs)，演示分阶段确认、按设备有限补发和收件去重。
- [ ] 运行示例和专项用例，验证确认丢失、设备隔离、重复消息和超时处理。

## 阶段 5 · 0.5.x · 框架集成与示例

- [x] 用 [Warp 0.4](./docs/warp.md) 直接接入核心会话、路由与传输托管接口，和 Axum 共用心跳处理。
- [x] 提供包含 HTTP 路由、WebSocket 鉴权、定向推送、摘流与优雅停机的[完整示例](./rust-wing-example/examples/warp_gateway/main.rs)。
- [ ] 运行 [Warp 专项用例](./rust-wing-example/examples/warp_gateway/tests.rs)和 Axum 回归测试，实测升级、连接替换、心跳、推送与停机清理。

## 阶段 6 · 1.0.0 · 稳定发布准备（当前）

- [x] 明确[公共 API 与协议兼容范围](./docs/release.md)、弃用策略、升级路径和回滚步骤。
- [x] 汇总平台与适配器组合、[容量实测](./docs/performance.md)、[故障恢复限制](./docs/cluster-recovery.md)和[部署指南](./docs/deployment.md)。
- [x] 增加[协议兼容用例](./rust-wing-core/tests/compatibility.rs)、各库使用说明和 [CI 打包检查](./.github/workflows/ci.yml)。
- [ ] 完成候选版本验证、授权核对和发布前清单，再正式发布。

## 待讨论的方向

以下方向尚未排入发布计划。第四阶段的应用层示例可用于评估可选扩展。

- 框架托管的业务消息确认（ACK）、持久化离线消息补偿和会话恢复。
- 多语言客户端 SDK 和可视化管理后台。
