# 可靠消息方案评估 / Delivery reliability

[示例代码](../rust-wing-example/examples/reliable_delivery.rs) · [故障模拟](../rust-wing-example/examples/reliable_delivery/transport.rs) · [集群恢复](./cluster-recovery.md)

## 哪一步可以确认什么

以向 Alice 的手机和平板发送一条通知为例。手机在本地，平板在另一节点。
两台设备都需要把通知存入各自的收件箱。发送端用同一个 `MessageId`，分别记录两台设备的确认进度。

| 阶段 | 发送端能观察到的信号 | 能确认的范围 |
| --- | --- | --- |
| 本地入队 | `DeliveryReport.local_sessions` | 有界写队列接受了数据帧。后续 socket 写入仍可能失败。 |
| 远端发布 | `remote_nodes`、`remote_failures` | 节点发布调用的结果。远端可能没有匹配会话，超时也可能发生在实际发布之后。 |
| 客户端接收 | 应用事件 `notice_ack`，阶段 `received` | 相应设备报告已解析通知，业务处理仍可能失败。 |
| 业务处理完成 | 同一设备、同一 ID 的 `processed` | 设备报告已按约定完成操作。本例的操作是写入设备收件箱。 |

普通数据帧的 `delivered()` 将本地会话数和远端节点数相加，不能用来推算收件人数。
`remote_attempts()` 只统计远端发布尝试。Close 帧走注销流程，心跳确认、WebSocket Pong 和
消息组件的消费位点都不能代替业务确认。涉及资金、权限等可信状态时，应由权威业务服务验证提交结果。

## 示例与预期过程

示例使用两个进程内管理器、内存路由和一个首次发布失败的 `NodePublisher`。它使用真实的发送接口和
会话队列，模拟设备消费和 ACK 回传。无需启动服务器、浏览器或消息组件。

```sh
cargo run --locked -p rust-wing-example --example reliable_delivery
```

| 轮次 | 手机 | 平板 | 发送端决策 |
| --- | --- | --- | --- |
| 首发 | 入队并写入收件箱，`processed` 丢失，随后断线 | 远端发布失败 | 报告应为本地 1、远端成功 0、远端失败 1。两台设备都待确认。 |
| 首次补发 | 仍离线，路由没有命中。随后用相同设备身份重连 | 写入收件箱并确认完成 | 只剩手机待确认。 |
| 第二次补发 | 新会话收到原 ID，发现收件箱已有同一通知，直接重发确认 | 跳过 | 两台设备各保存一条通知，待确认列表为空。 |

每轮发送结束后分别等待 100、200、400 毫秒。所有设备确认完成即可提前结束。最后一轮到期仍有未确认设备时，
示例列出设备并返回超时。等待时间仅用于演示，网络调用也会耗时。**以上为预期过程，尚未实测。**

[专项用例](../rust-wing-example/examples/reliable_delivery/tests.rs)覆盖首发部分失败、确认归属和乱序、重连后定向补发、
离线设备超时以及不可重试的错误。可用 `cargo test --locked -p rust-wing-example --example reliable_delivery` 单独运行。

## 消息与确认格式

`MessageId::generate()` 生成 UUID v7 的无连字符文本。已有业务事件 ID 时可用 `MessageId::new` 封装，
应用负责保证唯一性。首次发送之前生成并保存 ID，后续尝试沿用原始帧。不要用随重连变化的 `SessionId`
替代业务标识。`request_id`、`trace_id` 和 `seq` 保留各自的语义。

```rust
use rust_wing_core::{MessageId, OutboundFrame, Result, WsMessage};

fn build_notice() -> Result<(MessageId, OutboundFrame)> {
    let id = MessageId::generate();
    let notice = WsMessage::event("notice", serde_json::json!({
        "message_id": &id,
        "text": "Release ready"
    }))?;
    Ok((id, notice.to_text_frame()?))
}
```

这两个事件使用现有 v1 文本协议，事件名称由应用约定。以下为省略可选时间字段的示例。

```json
{"type":"event","event":"notice","data":{"message_id":"order-42-ready","text":"Release ready"}}
```

```json
{"type":"event","event":"notice_ack","data":{"message_id":"order-42-ready","stage":"received"}}
```

```json
{"type":"event","event":"notice_ack","data":{"message_id":"order-42-ready","stage":"processed"}}
```

- 发送端按 `(connection_type, user_id, client_id, message_id)` 记录进度。Axum 应用在
  `AxumMessageHandler::handle_text` 中解析事件，身份取自 `context.session`。客户端提供的身份字段不能决定确认归属。
- 只允许当前授权设备确认自己的待处理记录。重复 ACK 和迟到的接收确认不会撤销完成状态。
  即使先前的 `received` 丢失，也可以直接接受合法的 `processed`。
- 本例使用默认 `UniqueClient` 策略，首次发送面向 Alice 的所有设备，演示账户恰好只有这两台设备。
  若通知仅授权给部分设备，首次发送也要按设备定向。多会话模式下同一设备可能有多条连接，需要先确定业务按设备还是按会话确认。
- 收件箱按设备隔离。同一 ID、同一内容只写一次，收到副本时重新确认。相同 ID 却携带不同内容会返回错误。

## 部分失败如何处理

| 结果 | 建议处理 |
| --- | --- |
| `Ok(report)` 且 `remote_failures > 0` | 有远端发布失败。报告没有逐设备结果，用待确认记录确定补发目标。 |
| `Err(PartialDelivery { report, source })` | 本地已有进度，后续路由查询失败。保留进度，再根据原始错误判断能否重试。远端失败数为零时也可能还没开始发布。 |
| `Ok(report)` 且成功、失败计数均为零 | 当前没有确认入队或发布的目标。重连后按稳定设备标识查找新会话。 |
| 发布超时、调用取消、ACK 丢失 | 结果未知。保留原 ID，允许重复确认，限制补发次数和时间。 |
| 帧非法、消息过大、授权失效 | 停止补发，修正输入或重新授权。 |

示例实际注入远端发布失败。路由查询失败分支可以对照[核心 API 审查](./core-api-review.md)。
广播、房间或多端发送的成员可能随时间变化。需要逐设备确认时先确定授权接收范围，避免重发给后来加入的成员。

## 方案取舍与生产边界

- 在线状态提示等可由下一次刷新覆盖的消息，直接使用现有发送接口更简单。
- 必须确认的通知可采用本例的应用层事件。核心提供标识、路由、有界队列和投递报告，应用定义完成条件、超时、重试与补偿。
- 示例只保留一条消息的内存状态，进程退出后状态丢失。需要跨重启恢复时，在业务事务中保存外发记录和目标，
  用共享存储接收来自不同节点的 ACK。接收端将去重键和业务变更原子提交，提交成功后再确认。
- 生产环境限制每个接收者的待确认数量、字节数和记录有效期。重试增加抖动，去重记录至少覆盖重试与可能的延迟重放窗口。
  超出预算后由业务决定补拉、人工处理或过期。框架不自动持久化、补发或保证恰好一次处理。

## English summary

Generate one `MessageId` per logical event and reuse it across attempts. RustWing reports queue
accepts and node publishes. The example defines two application events over the existing v1
protocol. A device acknowledges receipt after decoding and completion after storing the notice.
The sender tracks each authenticated device independently and retries only those missing completion.

The in-process example simulates a failed remote publish, a lost completion ACK and a reconnect.
It allows two retries. Each device stores the notice once and acknowledges duplicates again.
The expected outcome is one inbox entry per device. Runtime validation is pending.
For restart recovery, persist pending recipients and commit deduplication together with the business change.
Applications own those guarantees and the meaning of completion.
