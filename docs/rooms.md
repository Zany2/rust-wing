# 房间与分组投递 / Rooms and group delivery

房间按**会话**管理。Alice 在手机和电脑上同时在线，只有手机加入房间时，电脑不会收到房间消息。
同一条会话可以加入多个房间。成员关系仅保存在当前 `RustWing` 实例中，克隆管理器共享同一份索引。
开启集群后，`send_to_room` 等单机接口仍只投递到当前节点。跨节点投递使用 `send_to_cluster_room` 系列接口。

A room belongs to one connection type on one manager. Clones share membership.
Each device joins separately. A replacement session must join again. Use the
`send_to_cluster_room` family to reach other nodes. Membership queries stay local.

## 从入房到投递 / Join and send

```rust
use rust_wing_core::{OutboundFrame, Result, RustWing, RustWingConfig};

#[tokio::main]
async fn main() -> Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    let alice = wing.accept_user("alice").await?;
    let mut bob = wing.accept_user("bob").await?;

    wing.join_room(&alice.session, "team")?;
    wing.join_room(&bob.session, "team")?;
    wing.join_room(&bob.session, "release")?;

    // Bob receives one copy across both rooms Bob 同时属于两个房间，只收到一份
    let report = wing.send_to_rooms_except(
        ["team", "release"],
        alice.session.id(),
        OutboundFrame::text("Release ready"),
    ).await?;
    println!("Queued: {}, frame: {:?}", report.local_sessions, bob.outbound.try_recv());

    wing.leave_room(&bob.session, "release")?;
    wing.shutdown().await?;
    Ok(())
}
```

[完整示例](../rust-wing-example/examples/rooms.rs) 还演示了同一用户多端、跨体系同名房间和临时批量发送。
示例直接使用内存会话，运行时无需外部服务。

```sh
cargo run --locked -p rust-wing-example --example rooms
```

## 成员与查询 / Membership and queries

| 接口 | 行为 |
| --- | --- |
| `join_room(&session, room)` | 成功加入返回 `true`，重复加入返回 `false`。首个成员创建房间。 |
| `leave_room(&session, room)` | 实际退出返回 `true`，原本不在房间返回 `false`。最后一位成员退出时清理房间。 |
| `list_session_rooms(&session)` | 返回该会话加入的房间，按 `RoomId` 排序。 |
| `list_rooms()` | 返回默认体系中非空房间的有序列表。 |
| `room_member_count(room)` | 返回会话数。同一用户的手机和电脑都加入时计为 2。 |
| `list_room_sessions(room)` | 返回当前可用成员的 `SessionSnapshot` 列表，顺序未指定。 |

`join_room`、`leave_room` 和 `list_session_rooms` 从会话取得连接体系。
其他查询和房间发送方法默认使用 `default`。添加 `_in` 后将连接体系作为第一个参数，
例如 `wing.list_room_sessions_in("game", "team")?`。缺失的房间返回空列表或零。

注册表中不存在的会话加入时返回 `SessionNotFound`。尚未完成接入或已经关闭但仍在注册表中的
会话返回 `SessionClosed`。会话注销、被替换、超时回收、队列满断开或直接调用
`Session::close` 时都会清理房间关系。自管传输退出时仍要调用 `unregister_with_cause`
完成会话和集群路由的清理。

Membership changes are idempotent. The first join creates the room and the last departure
removes it. Closing a session clears its memberships. Custom transports must still unregister
the session to release registry and presence state. Use the `_in` methods to select a connection
type explicitly, for example `send_to_room_in("game", "team", frame)`.

## 单机投递 / Local delivery

| 用途 | 接口 | 去重规则 |
| --- | --- | --- |
| 单个本地房间 | `send_to_room(room, frame)` | 每个会话一份 |
| 多个房间的并集 | `send_to_rooms(rooms, frame)` | 重复房间和重叠会话只处理一次 |
| 排除发送端 | `send_to_rooms_except(rooms, &session_id, frame)` | 仅排除指定会话，单房间可传 `["team"]` |
| 临时用户组 | `send_to_local_users_in(system, users, frame)` | 先按用户去重，再选取体系内该用户的所有本地会话 |
| 临时会话组 | `send_to_local_sessions_in(system, &ids, frame)` | 按 `SessionId` 去重，忽略其他体系及不存在的会话 |

房间参数接受 `RoomId`、`String` 或 `&str`。多个房间和用户接受可迭代集合。临时会话组接受
`&[SessionId]`。一次投递按选取目标时的成员快照执行。并发退房不会撤回已选取或已入队的消息。

所有方法先校验帧，再选取目标。普通帧沿用有界写队列及背压清理策略。`DeliveryReport.local_sessions`
统计成功入队的会话数，远端两个计数均为零。客户端是否已接收需要另行确认。
**Close 帧会注销选中的整个会话**，同时退出其所有房间，计数为实际注销数。仅退出一个房间请用 `leave_room`。

Room unions deduplicate by session ID. Leaving during a send does not recall messages
already selected for delivery. For ordinary frames the report counts local queue accepts.
A Close frame disconnects the selected sessions and removes all their memberships.

## 跨节点投递 / Cross-node delivery

| 用途 | 默认连接体系 | 指定连接体系 |
| --- | --- | --- |
| 单房间 | `send_to_cluster_room(room, frame)` | `send_to_cluster_room_in(system, room, frame)` |
| 多房间并集 | `send_to_cluster_rooms(rooms, frame)` | `send_to_cluster_rooms_in(system, rooms, frame)` |
| 排除一个会话 | `send_to_cluster_rooms_except(rooms, &id, frame)` | `send_to_cluster_rooms_except_in(system, rooms, &id, frame)` |

1. 每个节点独立维护自己的房间。发送端先处理本地成员，再向同一连接体系中有活跃路由的其他节点各发布一次。未启用集群时只处理本地成员。
2. 接收端按本地成员取并集并核对路由。核对期间退完所有目标房间的成员会被跳过，随后入队的消息不可撤回。各节点在不同时间取快照，跨节点迁移期间没有全局一致的成员快照。
3. `remote_nodes` 只统计发布成功的远端节点，可能包含没有目标成员的节点。`remote_failures` 统计发布失败的节点。已有本地投递后查询远端节点失败会返回带进度的 `PartialDelivery`，直接重试可能产生重复消息。
4. 新会话不会继承旧会话的房间。应用重新认证、授权后，在新节点调用 `join_room`。退出单个房间使用 `leave_room`。向房间发送 Close 会注销命中的会话。

The sender publishes once per remote node with live routes of the selected connection type.
Each receiver checks local membership and route ownership. Remote counts measure node
publishes and may include nodes with no matching members. Reauthorize and join again
after migration. See the [recovery and upgrade notes](./cluster-recovery.md).

[双节点示例](../rust-wing-example/examples/cluster_rooms.rs)使用同一个测试 Redis 和独立的键及频道前缀。
设置 `RUST_WING_REDIS_URL` 后运行以下命令。

```sh
cargo run --locked -p rust-wing-example --features redis --example cluster_rooms
```

## 频道、主题与授权 / Channels, topics and permission checks

- 持续订阅可直接使用房间。示例中 `channel:team` 和 `topic:release` 是应用约定的精确名称。
  前缀没有特殊含义，框架不做通配符匹配、历史重放或持久化订阅。
- 一次性通知可用批量用户或会话接口，无需创建临时房间。它们和房间共享本地投递与清理逻辑。
- 应用负责认证、入房与发送授权，限制可用房间名及每个会话的订阅数。不要将客户端输入直接当作授权依据。

Use room names for exact channel or topic subscriptions. For a one-off audience, use a batch
send without creating a room. Applications control access, naming and subscription limits.
