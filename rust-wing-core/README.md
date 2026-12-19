# rust-wing-core

Framework-independent WebSocket sessions, bounded outbound queues, rooms and cluster contracts.
管理 WebSocket 会话、有界出站队列和房间，定义集群路由契约。

```rust
use rust_wing_core::{OutboundFrame, RustWing, RustWingConfig};

#[tokio::main]
async fn main() -> rust_wing_core::Result<()> {
    let wing = RustWing::from_config(RustWingConfig::default()).await?;
    // Assume the application has authenticated Alice 假定应用已完成 Alice 的身份认证
    let mut accepted = wing.accept_user("alice").await?;
    let frame = OutboundFrame::text("hello");
    let report = wing.send_to_user("alice", frame.clone()).await?;
    assert_eq!(report.local_sessions, 1);
    assert_eq!(accepted.outbound.recv().await, Some(frame));
    wing.shutdown().await?;
    Ok(())
}
```

In a gateway, drain each queue into its socket. A successful enqueue only confirms local acceptance.
接入网关时需将队列中的帧写入对应连接。入队成功仅表示本地已接收。

[Source and examples / 源码与示例](https://github.com/Zany2/rust-wing)
