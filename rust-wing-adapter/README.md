# rust-wing-adapter

Memory adapters and external broker message types are available by default.
默认提供内存适配器与外部消息类型。

```rust
use rust_wing_adapter::{ExternalMessage, ExternalMessageTarget, external_message_from_json};

let input = br#"{
    "target": {"type": "user", "user_id": "alice"},
    "payload": {"kind": "text", "data": "hello"}
}"#;
let message = external_message_from_json(input)?;
assert_eq!(message, ExternalMessage::text(ExternalMessageTarget::user("alice"), "hello"));
# Ok::<(), rust_wing_core::RustWingError>(())
```

Enable `redis` for managed distributed routing. Add `nats` or `kafka` to change the
node transport. Kafka requires a non-Windows host. Keep external messages and
internal cluster envelopes on separate channels.
托管分布式路由需要启用 `redis`，可叠加 `nats` 或 `kafka` 切换节点传输。
Kafka 需要非 Windows 主机。外部消息与集群内部信封应使用独立通道。

[Source and examples / 源码与示例](https://github.com/Zany2/rust-wing)
