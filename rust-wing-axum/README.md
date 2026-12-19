# rust-wing-axum

WebSocket upgrades, authentication hooks and HTTP delivery routes for Axum 0.8.
为 Axum 0.8 提供 WebSocket 升级、鉴权扩展和 HTTP 投递路由。

```rust
use rust_wing_axum::{ApiKeySendApiGuard, send_api_router};
use rust_wing_core::RustWing;

fn internal_routes(wing: RustWing, key: String) -> axum::Router {
    send_api_router(wing, ApiKeySendApiGuard::new(key))
}
```

Supply a nonempty key from application configuration. The guard checks `x-api-key` on
the HTTP API. Authenticate WebSocket clients separately with `upgrade_with_auth`.
请从应用配置传入非空密钥。HTTP 接口校验 `x-api-key`，WebSocket 客户端需通过
`upgrade_with_auth` 单独鉴权。

[Source and examples / 源码与示例](https://github.com/Zany2/rust-wing)
