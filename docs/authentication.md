# 认证与生产接入参考 / Authentication and integration reference

RustWing 管理连接和投递，应用负责认证来源及业务授权。本模块提供升级前的认证期限、
可选的精确 Origin 规则，以及用户接口和内部管理接口分离的可运行参考。框架没有替
应用选择 JWT、账号系统或会话存储。

RustWing owns connection management and delivery. The application owns identity
verification and business authorization. This module provides pre-upgrade deadlines,
explicit Origin rules, and a runnable integration reference without choosing an
identity provider or implementing a login system.

## 升级前的保护 / Before upgrading

现有 `upgrade_with_auth` 和 `upgrade_with_auth_default_handler` 签名不变，现在默认
最多等待认证器 `10s`。需要显式 Origin 规则或其他认证期限时，使用：

```rust
use std::time::Duration;
use rust_wing_axum::{AxumAuthPolicy, upgrade_with_auth_policy};

let policy = AxumAuthPolicy::default()
    .with_timeout(Duration::from_secs(3))?
    .with_allowed_origins(["https://app.example.com", "https://admin.example.com"])?;

// ws, wing, context, authenticator and handler come from the application's route
let response = upgrade_with_auth_policy(
    ws, wing, context, authenticator, handler, policy,
).await;
```

处理顺序为 Origin 检查 → 应用认证 → 框架就绪检查 → HTTP 101 → 会话接入。Origin
被拒绝时不调用认证器；认证被拒绝、超时或后端失败时，不发送 101，也不创建会话。
认证成功后仍会复查就绪状态，并保留现有升级后接入检查。认证与就绪状态的竞态关闭
规则继续见部署文档。

| 结果 / Outcome | HTTP | 行为 / Behavior |
| --- | --- | --- |
| Origin 不在允许列表、缺失或重复 | 403 | 升级前拒绝；未显式允许缺失时，要求恰好一个匹配值。 |
| 应用认证返回 4xx | 保留认证器状态码 | 消息作为应用选择的公开错误返回。 |
| 认证超时 | 504 | 释放认证 future，返回通用错误。 |
| 应用认证返回 5xx | 保留认证器状态码 | 响应消息统一为 `authentication unavailable`，隐藏后端细节。 |
| 认证成功但运行时未就绪 | 503 | 升级前拒绝接入。 |

允许列表只接受序列化的 `http://host[:port]` 或 `https://host[:port]`，不包含路径、
尾部 `/`、查询、fragment、userinfo 或通配符。它与请求头原值精确匹配，不做后缀匹配，
也不归一化大小写或默认端口；配置浏览器实际发送的 Origin，例如
`https://app.example.com`。`null`、合并值及重复 Origin 头均不匹配。

默认策略未配置允许列表，以保留现有客户端行为；启用检查需要调用
`with_allowed_origins`。配置列表后，缺失 Origin 默认拒绝。确实需要不带 Origin 的
原生客户端时，可显式使用 `with_allow_missing_origin(true)`；这只放行缺失情况，
不会放行携带错误 Origin 的请求。原生客户端能伪造 Origin，因此 Origin 从不代替
凭据校验或业务授权。

The existing authentication helpers now wait at most ten seconds. The policy helper
checks Origin before invoking authentication, and authenticates before readiness
and HTTP 101. An enabled allowlist uses exact serialized HTTP(S) origins. Missing
Origin is denied unless explicitly allowed; malformed, combined, or duplicate values
do not match. The default policy leaves Origin checking unconfigured for compatibility.
Timeouts return 504 and drop the authentication future. Authentication 5xx responses
retain their status but use a generic body; public 4xx messages remain application-owned.

## 参考示例 / Runnable reference

新增示例为 `rust-wing-example/examples/authenticated.rs`。原来的默认示例仍使用演示
用户头／query，行为不变。新示例也明确使用**单账号环境令牌演示校验器**，用于展示
校验后的身份如何进入框架；它不是生产登录服务，没有令牌签发、过期、轮换或吊销。
部署时将 `DemoTokenAuth` 替换为应用自己的认证实现。

示例在监听之前要求两个不同的、至少 32 个可见 ASCII 字节的令牌，以及一个有效
Origin。长度检查只是配置检查，不证明令牌具有足够随机性。PowerShell 可生成两份
独立随机演示凭据，并在当前终端中运行：

```powershell
$referenceRng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$referenceBytes = New-Object byte[] 32
$referenceRng.GetBytes($referenceBytes)
$env:RUST_WING_REFERENCE_USER_TOKEN = [Convert]::ToBase64String($referenceBytes)
$referenceRng.GetBytes($referenceBytes)
$env:RUST_WING_REFERENCE_ADMIN_KEY = [Convert]::ToBase64String($referenceBytes)
$referenceRng.Dispose()
$env:RUST_WING_REFERENCE_ORIGIN = 'https://app.example.test'
cargo run -p rust-wing-example --example authenticated --locked
```

它仅绑定 `127.0.0.1:3001`，使用 standalone 管理器。环境变量不通过请求覆盖，缺失
或非法配置会阻止启动；不要把测试中的固定字符串当成部署凭据。

| 路由 / Route | 凭据 / Credential | 权限 / Scope |
| --- | --- | --- |
| `GET /health` | 无 | 只返回静态 HTTP 存活信息。 |
| `GET /me` | `Authorization: Bearer <user token>` | 只读取认证结果对应的连接体系和用户的会话。 |
| `GET /ws` | 同一用户凭据及允许的 Origin | 通过认证结果构建 `Identity`，管理 Echo WS。 |
| `/internal/...` | `x-api-key: <admin key>` | 原有发送、断开、诊断和指标接口，具备整组管理权限。 |

例如在拥有相同环境变量的客户端终端中：

```powershell
curl.exe -H "Authorization: Bearer $env:RUST_WING_REFERENCE_USER_TOKEN" http://127.0.0.1:3001/me
curl.exe -H "x-api-key: $env:RUST_WING_REFERENCE_ADMIN_KEY" http://127.0.0.1:3001/internal/health/ready
```

演示用户固定为服务端校验后选择的 `reference-user`，连接体系为 `default`。
`?user_id=bob&connection_type=admin` 不会改变身份。用户令牌不能调用内部管理路由；
管理密钥可以向其他用户发送消息，因此只交给可信后端。`/internal/metrics` 也沿用
该管理密钥；生产监控宜使用应用单独配置的只读权限，避免共享整组管理权限。

示例使用 Bearer 请求头，适用于能设置请求头的原生客户端。浏览器原生 `WebSocket`
API 不能任意设置 Authorization 头；浏览器应用应将认证器替换为已有的安全 Cookie／
session 校验，不要把用户 ID 或 URL query 中的令牌直接当作可信身份。浏览器 Origin
应配置为页面的真实源，并在客户端重连时重新认证。

`authenticated.rs` is a single-account demo verifier showing integration boundaries,
not a production token service. It requires distinct user/admin secrets and an
explicit allowed Origin before binding loopback port 3001. `/me` uses verified
identity only, `/ws` applies the policy, and `/internal` exposes trusted administrative
operations under a separate key. Browser WebSocket clients cannot set arbitrary
Authorization headers; replace the demo with the application's cookie/session
authentication rather than moving credentials into query parameters.

## 管理授权与错误边界 / Administrative authorization

发送 router 的保护器现在默认最多等待 `10s`；超时返回 504，释放其授权 future。
该期限覆盖保护器等待，不覆盖整个请求体接收或业务投递。`ApiKeySendApiGuard`
对空配置返回 503，对缺失头返回 401，对错误值返回 403，对重复凭据头返回 400。
认证／授权的 5xx 响应均隐藏原消息，API key 的 `Debug` 输出也不包含密钥值。

`AxumSendApiGuard` 的输入只有请求头，代表整组接口的保护，不具备按目标用户、
会话、体系或具体操作授权的完整上下文。面向终端用户的业务接口应像 `/me` 一样，
先解析经过验证的主体，再在调用 RustWing API 之前检查目标权限。不要把一个通过
Header 校验的普通用户直接授权给通用广播／断开接口。

认证回调负责校验实际凭据及应用权限，例如账号是否有效、session 是否过期，以及
使用 JWT 时的签名、issuer、audience 和有效期。认证 RPC 需要有自己的网络期限，
future 被取消后继续运行的后台任务也由应用管理。框架的连接／接入预算从认证后才
开始计量，升级前的 socket、HTTP 请求和认证并发仍应由入口或应用限制。

4xx 的认证错误消息由应用选择为公开内容，不要直接塞入令牌、Cookie 或后端响应；
日志同样不应记录完整认证请求头或包含凭据的 URI。框架隐藏 5xx 文本不替代应用侧
的错误分类和日志管理。

Management guards also have a ten-second deadline. Empty API-key configuration
fails closed, duplicate key headers are rejected, and 5xx authentication/authorization
bodies are generic. Header-only guards protect an administrative API as a group;
per-target business authorization belongs before the application's RustWing calls.
Applications must validate real credentials, manage cancellation of their own
background work, and bound pre-authentication requests independently of core budgets.

## 代理、关闭与验证 / Proxying, shutdown, and verification

生产入口应提供 WSS／TLS。代理须原样转发 Origin，不要把请求 Origin 重写为白名单
值，也不要把可由客户端伪造的用户头当作认证结果。使用现有 Nginx 示例时，新参考
服务端口为 3001；公共入口只转发需要的业务路径，内部管理路径保持在可信网络。
健康探测使用 `/internal/health/ready` 时须携带管理凭据。

新示例处理 Ctrl+C，Unix 上还处理 SIGTERM，先摘流、等待 5 秒示例传播窗口，再执行
核心有界关闭，最后最多等待 HTTP 关闭 5 秒。单机示例总预算约 20 秒；部署系统须
增加调度余量，并按真实入口传播期限调整窗口。关闭流程不迁移 TCP 连接，也不等待
业务 ACK；客户端应重新连接并认证。完整部署职责见 [部署说明](./deployment.md)。

测试不启动长期服务：

```sh
cargo test -p rust-wing-axum --test auth --locked
cargo test -p rust-wing-axum --lib --locked
cargo test -p rust-wing-example --example authenticated --locked
```

真实 socket 测试覆盖 Origin 拒绝、认证取消、5xx 状态与隐藏文本、就绪优先级、
可信身份和缺失 Origin 的显式例外；HTTP 测试覆盖空密钥、重复头、授权超时、用户
查询范围及管理边界。CI 在 Windows/Linux 上运行参考示例测试；外部身份服务、
Cookie 策略、TLS 和代理部署仍需要应用自己的环境验证。

Terminate TLS at a trusted entry point, preserve the client's Origin, and keep
administrative paths private. The reference drains before bounded core and HTTP
shutdown. Socket and HTTP tests verify the integration boundary; they do not validate
an external identity provider, browser cookie configuration, or TLS deployment.
