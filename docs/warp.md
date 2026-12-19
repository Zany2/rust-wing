# Warp 接入指南 / Warp integration

[入口与停机](../rust-wing-example/examples/warp_gateway/main.rs) · [HTTP 与鉴权](../rust-wing-example/examples/warp_gateway/routes.rs) · [WebSocket 传输](../rust-wing-example/examples/warp_gateway/socket.rs) · [专项用例](../rust-wing-example/examples/warp_gateway/tests.rs)

Warp 0.4 和 Axum 都运行在 Tokio 上。这个示例使用 Warp 的 Filter 组合路由，直接调用
`rust-wing-core` 完成会话接入、心跳、推送和注销。Warp 代码位于 `rust-wing-example`，
通过可选的 `warp` 特性编译。示例使用单机内存会话，无需 Redis。

## 1. 启动本地演示

在项目根目录打开 PowerShell，配置两个不同的凭据，每个至少 32 个可见 ASCII 字符。
以下值是公开的演示数据，仅限回环地址。请勿在实际部署中使用。

```powershell
$env:RUST_WING_REFERENCE_USER_TOKEN = 'demo-user-token-for-local-warp-0001'
$env:RUST_WING_REFERENCE_ADMIN_KEY = 'demo-admin-key-for-local-warp-0002'
cargo run --locked -p rust-wing-example --features warp --example warp_gateway
```

示例监听 `127.0.0.1:3002`。用户令牌固定映射到 `default` 体系的 `alice`，客户端标识为空。
查询参数不能改变身份。默认 `UniqueClient` 策略下，同一身份再次接入会替换旧会话。

| 接口 | 需要的请求头 | 行为 |
| --- | --- | --- |
| `GET /health/ready` | 无 | 运行中返回 200，摘流时返回 503。 |
| `GET /me` | `Authorization: Bearer <用户令牌>` | 只返回当前用户在本节点的会话。 |
| `GET /ws` | 同上，另加 `Origin: http://127.0.0.1:3002` | 完成握手后注册会话，处理内置心跳，回显普通文本和二进制消息。 |
| `POST /internal/push` | `X-API-Key: <管理密钥>`、`Content-Type: application/json`、`Content-Length` | 按 `user_id` 向默认体系发送文本，整个 JSON 请求体上限 64 KiB。 |

用户凭据不匹配返回 401，Origin 不匹配或管理密钥不匹配返回 403。重复的鉴权请求头会被拒绝。
浏览器原生 WebSocket API 无法直接指定 Authorization 请求头。下面使用能设置请求头的客户端。

## 2. 建立会话、发送心跳并推送

在第二个 PowerShell 窗口使用同一对演示凭据。先等心跳确认，再查询会话，避免 HTTP 升级完成时核心仍在接入。

```powershell
$userHeaders = @{ Authorization = 'Bearer demo-user-token-for-local-warp-0001' }
$adminHeaders = @{ 'X-API-Key' = 'demo-admin-key-for-local-warp-0002' }
$base = 'http://127.0.0.1:3002'
Invoke-RestMethod "$base/health/ready"

$client = [System.Net.WebSockets.ClientWebSocket]::new()
$client.Options.SetRequestHeader('Authorization', $userHeaders.Authorization)
$client.Options.SetRequestHeader('Origin', $base)
$deadline = [System.Threading.CancellationTokenSource]::new([TimeSpan]::FromSeconds(30))
$ct = $deadline.Token
try {
    $client.ConnectAsync([uri]'ws://127.0.0.1:3002/ws', $ct).GetAwaiter().GetResult()
    $heartbeat = '{"type":"heartbeat","request_id":"demo","data":{"client_time":42}}'
    $data = [ArraySegment[byte]]::new([Text.Encoding]::UTF8.GetBytes($heartbeat))
    $client.SendAsync($data, [System.Net.WebSockets.WebSocketMessageType]::Text, $true, $ct).GetAwaiter().GetResult()
    $buffer = [ArraySegment[byte]]::new([byte[]]::new(4096))
    $ack = $client.ReceiveAsync($buffer, $ct).GetAwaiter().GetResult()
    [Text.Encoding]::UTF8.GetString($buffer.Array, 0, $ack.Count)

    Invoke-RestMethod "$base/me" -Headers $userHeaders
    $body = @{ user_id = 'alice'; text = 'Hello from Warp' } | ConvertTo-Json -Compress
    Invoke-RestMethod "$base/internal/push" -Method Post -Headers $adminHeaders -ContentType 'application/json' -Body $body
    $notice = $client.ReceiveAsync($buffer, $ct).GetAwaiter().GetResult()
    [Text.Encoding]::UTF8.GetString($buffer.Array, 0, $notice.Count)
    $client.CloseAsync([System.Net.WebSockets.WebSocketCloseStatus]::NormalClosure, 'done', $ct).GetAwaiter().GetResult()
} finally {
    $client.Dispose()
    $deadline.Dispose()
}
Invoke-RestMethod "$base/me" -Headers $userHeaders
```

预期先收到带有相同 `request_id` 的 `heartbeat_ack`，再看到本人会话和 `Hello from Warp`。
推送结果中的 `local_sessions` 表示本地成功入队数，客户端收件需单独确认。向未在线的用户发送会返回零。
关闭后，会话会在注销完成时从 `/me` 中消失。示例只读取两条小消息，通用客户端应读到 `EndOfMessage` 并处理 Close。

## 3. 接入与退出顺序

1. Warp 在升级前校验用户凭据、Origin 和运行时就绪状态，按核心配置限制单帧及整条消息大小。
   若升级后 `accept` 遇到容量不足或运行时已摘流，发送 Close 1013，其他接入错误发送 1011。
2. `spawn_session_transport` 托管读写循环。应用数据经过 `Session::check_inbound` 后，
   文本交给 `RustWing::try_handle_heartbeat_text`。返回 `true` 表示心跳已处理，
   返回 `false` 时应按普通消息刷新活跃状态并执行应用逻辑。内置协议版本不支持时拒绝该心跳。
3. 出站数据经过同一有界队列，显式写入最多等待 5 秒。独立的关闭信号允许队列饱和时仍发起关闭。
   本端发出 Close 后最多等待 1 秒接收回复。退出时调用 `unregister_with_cause`，任务取消时核心也会清理会话。
4. 在服务窗口按 Ctrl+C，或在 Unix 发送 SIGTERM。示例先调用 `start_draining`，保留 2 秒供就绪状态传播，
   期间拒绝新升级，已有会话仍可接收推送。随后停止监听并调用 `shutdown`。核心默认关闭期限 10 秒，
   HTTP 退出总等待时间从开始摘流算起最多 15 秒。

**生产接入**需要替换固定用户映射，校验凭据有效期和权限，按部署配置可信 Origin、TLS、接入速率与管理路由的访问范围。
不要把令牌放进 URL。业务消息持久化与处理确认见[可靠消息方案](./reliable-delivery.md)。

## 后续验证 / Verification

```sh
cargo check --locked -p rust-wing-example --features warp --all-targets
cargo test --locked -p rust-wing-example --features warp --example warp_gateway
cargo test --locked -p rust-wing-axum
```

运行时结果待验证。专项用例包括凭据配置、升级前拒绝、请求体限制、心跳、二进制回显、用户隔离、
摘流期间推送、连接替换和传输任务回收。WebSocket 用例使用临时本地端口。

The optional Warp example uses the core manager directly. Run it with the two demo credentials
above. Connect to `ws://127.0.0.1:3002/ws` with the bearer token and the exact Origin shown in
the table. The demo maps that token to Alice. Use the separate admin key to post a text message
to `/internal/push`. A successful queue insertion does not confirm receipt. Ctrl+C or SIGTERM
starts draining before shutdown. Replace demo authentication and configure TLS before deployment.
