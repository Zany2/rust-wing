use std::{net::SocketAddr, time::Duration};

use async_trait::async_trait;
use axum::{
    Router,
    extract::{State, ws::WebSocketUpgrade},
    http::{HeaderMap, Uri},
    response::Response,
    routing::get,
};
use futures_util::{SinkExt, StreamExt};
use rust_wing_axum::{
    AxumAuthContext, AxumAuthError, AxumAuthenticator, AxumMessageContext, AxumMessageHandler,
    upgrade_with_auth, upgrade_with_handler,
};
use rust_wing_core::{
    DisconnectCause, Identity, OutboundFrame, RustWing, RustWingConfig, SessionEvent,
};
use serde_json::json;
use tokio::{
    net::TcpListener,
    sync::{broadcast, oneshot},
    task::JoinHandle,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{
        Error, Message,
        client::IntoClientRequest,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

// Bind only an ephemeral loopback listener and abort it on failed assertions 仅绑定临时本地监听端口，并在断言失败时取消服务
struct TestServer {
    wing: RustWing,
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    async fn start() -> Self {
        Self::with_config(RustWingConfig::default().with_maintenance_enabled(false)).await
    }

    async fn with_config(config: RustWingConfig) -> Self {
        let wing = RustWing::from_config(config).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let racing = Router::new().route("/racing", get(ws_handler)).route_layer(
            axum::middleware::from_fn_with_state(wing.clone(), degrade_after_response),
        );
        let app = Router::new()
            .route("/ws", get(ws_handler))
            .route("/auth", get(auth_handler))
            .merge(racing)
            .with_state(wing.clone());
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        Self {
            wing,
            address,
            stop: Some(stop),
            task,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("ws://{}{path}", self.address)
    }

    async fn shutdown(mut self) {
        self.wing.shutdown().await.unwrap();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        tokio::time::timeout(TEST_TIMEOUT, &mut self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct EchoHandler;

#[async_trait]
impl AxumMessageHandler for EchoHandler {
    async fn handle_text(
        &self,
        context: AxumMessageContext,
        text: String,
    ) -> rust_wing_core::Result<()> {
        let frame = if text == "close" {
            OutboundFrame::close("handler done")
        } else {
            OutboundFrame::text(text)
        };
        context.session.enqueue(frame)
    }
    async fn handle_binary(
        &self,
        context: AxumMessageContext,
        bytes: Vec<u8>,
    ) -> rust_wing_core::Result<()> {
        context.session.enqueue(OutboundFrame::binary(bytes))
    }
}

struct TokenAuth;

#[async_trait]
impl AxumAuthenticator for TokenAuth {
    async fn authenticate(&self, context: AxumAuthContext) -> Result<Identity, AxumAuthError> {
        match context
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
        {
            Some("Bearer allowed") => Ok(Identity::default_connection("alice")),
            Some("Bearer forbidden") => Err(AxumAuthError::forbidden("forbidden")),
            _ => Err(AxumAuthError::unauthorized("missing token")),
        }
    }
}

// Flip readiness after preflight but before Hyper completes the upgrade 在预检后、Hyper 完成升级前切换就绪状态
async fn degrade_after_response(
    State(wing): State<RustWing>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let response = next.run(request).await;
    wing.set_node_subscriber_ready(false);
    response
}

async fn ws_handler(ws: WebSocketUpgrade, State(wing): State<RustWing>) -> Response {
    upgrade_with_handler(ws, wing, Identity::default_connection("alice"), EchoHandler)
}

async fn auth_handler(
    ws: WebSocketUpgrade,
    State(wing): State<RustWing>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    upgrade_with_auth(
        ws,
        wing,
        AxumAuthContext { headers, uri },
        TokenAuth,
        EchoHandler,
    )
    .await
}

async fn event(events: &mut broadcast::Receiver<SessionEvent>) -> SessionEvent {
    tokio::time::timeout(TEST_TIMEOUT, events.recv())
        .await
        .unwrap()
        .unwrap()
}

// Real sockets enforce rate limits before a second business callback 真实 socket 在第二次业务回调前执行限流
#[tokio::test]
async fn websocket_rate_limit_closes_and_cleans_session() {
    let server = TestServer::with_config(
        RustWingConfig::default()
            .with_maintenance_enabled(false)
            .with_resource_limits(rust_wing_core::ResourceLimits {
                inbound_messages_per_second: 1,
                ..rust_wing_core::ResourceLimits::default()
            }),
    )
    .await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = connect_async(server.url("/ws")).await.unwrap();
    event(&mut events).await;
    client.send(Message::Text("one".into())).await.unwrap();
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("one".into())
    );
    client.send(Message::Binary(vec![2].into())).await.unwrap();
    let close = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1008));
    let _ = client.flush().await;
    assert!(
        matches!(event(&mut events).await, SessionEvent::Disconnected { cause: DisconnectCause::ApplicationError { message }, .. } if message.contains("rate limit"))
    );
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    drop(client);
    server.shutdown().await;
}

// Unsupported built-in versions close the wire connection without a heartbeat acknowledgement 不支持的内置版本关闭连接，不发送心跳确认
#[tokio::test]
async fn websocket_unsupported_heartbeat_version_closes_with_metrics() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = connect_async(server.url("/ws")).await.unwrap();
    event(&mut events).await;
    client
        .send(Message::Text(
            json!({"version":99,"type":"heartbeat"}).to_string().into(),
        ))
        .await
        .unwrap();
    let close = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1008));
    let _ = client.flush().await;
    assert!(
        matches!(event(&mut events).await, SessionEvent::Disconnected { cause: DisconnectCause::ApplicationError { message }, .. } if message.contains("unsupported protocol version"))
    );
    let stats = server.wing.stats_snapshot().unwrap();
    assert_eq!(stats.inbound_frames_accepted_total, 1);
    assert_eq!(stats.outbound_frames_enqueued_total, 0);
    assert_eq!(stats.outbound_frames_written_total, 1);
    assert_eq!(stats.outbound_write_failures_total, 0);
    assert_eq!(stats.local_connections, 0);
    drop(client);
    server.shutdown().await;
}

// Draining rejects new upgrades while established sockets continue business traffic 摘流拒绝新升级，已有 socket 继续业务通信
#[tokio::test]
async fn websocket_draining_preserves_established_connections() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = connect_async(server.url("/ws")).await.unwrap();
    event(&mut events).await;
    server.wing.start_draining();
    let rejected = connect_async(server.url("/ws")).await.unwrap_err();
    assert!(matches!(rejected, Error::Http(response) if response.status().as_u16() == 503));
    client
        .send(Message::Text("still connected".into()))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("still connected".into())
    );
    assert_eq!(server.wing.connection_count().unwrap(), 1);
    drop(client);
    event(&mut events).await;
    server.shutdown().await;
}

// Oversized wire payloads are rejected before business dispatch 超大线上负载在业务派发前被拒绝
#[tokio::test]
async fn websocket_message_size_limit_cleans_session() {
    let server = TestServer::with_config(
        RustWingConfig::default()
            .with_maintenance_enabled(false)
            .with_resource_limits(rust_wing_core::ResourceLimits {
                max_message_bytes: 128,
                ..rust_wing_core::ResourceLimits::default()
            }),
    )
    .await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = connect_async(server.url("/ws")).await.unwrap();
    event(&mut events).await;
    client
        .send(Message::Text("x".repeat(129).into()))
        .await
        .unwrap();
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Disconnected {
            cause: DisconnectCause::TransportError { .. },
            ..
        }
    ));
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    drop(client);
    server.shutdown().await;
}

// Capacity rejection does not replace the existing authenticated session 容量拒绝不替换已认证的现有会话
#[tokio::test]
async fn websocket_connection_limit_preserves_existing_session() {
    let server = TestServer::with_config(
        RustWingConfig::default()
            .with_maintenance_enabled(false)
            .with_resource_limits(rust_wing_core::ResourceLimits {
                max_connections: 1,
                ..rust_wing_core::ResourceLimits::default()
            }),
    )
    .await;
    let mut events = server.wing.subscribe_session_events();
    let (mut first, _) = connect_async(server.url("/ws")).await.unwrap();
    event(&mut events).await;
    let (mut rejected, _) = connect_async(server.url("/ws")).await.unwrap();
    let close = tokio::time::timeout(TEST_TIMEOUT, rejected.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1013));
    let _ = rejected.flush().await;
    first.send(Message::Text("alive".into())).await.unwrap();
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, first.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("alive".into())
    );
    assert_eq!(server.wing.connection_count().unwrap(), 1);
    drop(first);
    event(&mut events).await;
    drop(rejected);
    server.shutdown().await;
}

// HTTP rejection occurs before a 101 response and before session creation HTTP 拒绝发生在 101 响应与会话创建之前
#[tokio::test]
async fn websocket_rejects_unready_runtime_before_upgrade() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    server.wing.set_node_subscriber_ready(false);
    let error = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, Error::Http(response) if response.status().as_u16() == 503));
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    server.wing.shutdown().await.unwrap();
    let error = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, Error::Http(response) if response.status().as_u16() == 503));
    server.shutdown().await;
}

// Authentication errors keep priority over runtime readiness 认证错误优先于运行时就绪检查
#[tokio::test]
async fn websocket_auth_errors_are_preserved_while_unready() {
    let server = TestServer::start().await;
    server.wing.set_node_subscriber_ready(false);
    for (token, status) in [
        (None, 401),
        (Some("Bearer forbidden"), 403),
        (Some("Bearer allowed"), 503),
    ] {
        let mut request = server.url("/auth").into_client_request().unwrap();
        if let Some(token) = token {
            request
                .headers_mut()
                .insert("authorization", token.parse().unwrap());
        }
        let error = tokio::time::timeout(TEST_TIMEOUT, connect_async(request))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, Error::Http(response) if response.status().as_u16() == status));
    }
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    server.shutdown().await;
}

// A client Close receives the matching response and produces one typed disconnect 客户端 Close 收到对应响应且仅产生一次类型化断开
#[tokio::test]
async fn websocket_client_close_receives_reply() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, response) =
        tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(response.status().as_u16(), 101);
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Connected { .. }
    ));
    let close = CloseFrame {
        code: CloseCode::Away,
        reason: "leaving".into(),
    };
    client
        .send(Message::Close(Some(close.clone())))
        .await
        .unwrap();
    let reply = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply, Message::Close(Some(close)));
    assert!(
        matches!(event(&mut events).await, SessionEvent::Disconnected {
        cause: DisconnectCause::ClientClosed { code: Some(1001), reason: Some(reason) }, ..
    } if reason == "leaving")
    );
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    drop(client);
    server.shutdown().await;
}

// Upgrade, Ping/Pong, framework heartbeats, and business messages work over a real socket 真实 socket 上验证升级、Ping/Pong、框架心跳与业务消息
#[tokio::test]
async fn websocket_round_trips_after_readiness_recovers() {
    let server = TestServer::start().await;
    server.wing.set_node_subscriber_ready(false);
    server.wing.set_node_subscriber_ready(true);
    let mut events = server.wing.subscribe_session_events();
    let mut request = server.url("/auth").into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", "Bearer allowed".parse().unwrap());
    let (mut client, _) = tokio::time::timeout(TEST_TIMEOUT, connect_async(request))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Connected { .. }
    ));
    client
        .send(Message::Ping(b"probe".to_vec().into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(pong, Message::Pong(b"probe".to_vec().into()));
    client
        .send(Message::Text(
            json!({"type":"heartbeat", "request_id":"h1", "data":{"client_time":42}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let ack = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let ack: serde_json::Value = serde_json::from_str(ack.to_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "heartbeat_ack");
    assert_eq!(ack["request_id"], "h1");
    assert_eq!(ack["data"]["client_heartbeat_time"], 42);
    client.send(Message::Text("hello".into())).await.unwrap();
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Text("hello".into())
    );
    client
        .send(Message::Binary(vec![1, 2, 3].into()))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Binary(vec![1, 2, 3].into())
    );
    client.send(Message::Close(None)).await.unwrap();
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Close(None)
    );
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Disconnected {
            cause: DisconnectCause::ClientClosed {
                code: None,
                reason: None
            },
            ..
        }
    ));
    drop(client);
    server.shutdown().await;
}

// Shutdown sends Close and waits for the peer acknowledgement before completing 关闭发送 Close，并在完成前等待对端确认
#[tokio::test]
async fn websocket_shutdown_waits_for_close_acknowledgement() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap();
    event(&mut events).await;
    let wing = server.wing.clone();
    let stopping = tokio::spawn(async move { wing.shutdown().await });
    let close = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if frame.reason == "runtime shutdown"));
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    assert!(!stopping.is_finished());
    client.flush().await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Disconnected {
            cause: DisconnectCause::RuntimeShutdown,
            ..
        }
    ));
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    drop(client);
    server.shutdown().await;
}

// An unresponsive close peer cannot hold runtime shutdown indefinitely 不回应关闭的客户端不能无限阻塞运行时关闭
#[tokio::test]
async fn websocket_shutdown_bounds_silent_close_peer() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap();
    event(&mut events).await;
    let wing = server.wing.clone();
    let stopping = tokio::spawn(async move { wing.shutdown().await });
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Close(_)
    ));
    // Reading queues the client's automatic response; do not flush it 读取会排入客户端自动响应，此处故意不刷出
    tokio::time::timeout(TEST_TIMEOUT, stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    drop(client);
    server.shutdown().await;
}

// Concurrent server traffic must not prevent a client's close acknowledgement 并发服务端消息不能阻止客户端关闭响应
#[tokio::test]
async fn websocket_client_close_survives_queued_server_traffic() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap();
    event(&mut events).await;
    for _ in 0..12 {
        server
            .wing
            .send_to_user("alice", OutboundFrame::text("in flight"))
            .await
            .unwrap();
    }
    let close = CloseFrame {
        code: CloseCode::Normal,
        reason: "done".into(),
    };
    client
        .send(Message::Close(Some(close.clone())))
        .await
        .unwrap();
    let reply = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let message = client.next().await.unwrap().unwrap();
            if matches!(message, Message::Close(_)) {
                break message;
            }
            assert!(matches!(message, Message::Text(_)));
        }
    })
    .await
    .unwrap();
    assert_eq!(reply, Message::Close(Some(close)));
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Disconnected {
            cause: DisconnectCause::ClientClosed {
                code: Some(1000),
                ..
            },
            ..
        }
    ));
    drop(client);
    server.shutdown().await;
}

// Dropping TCP without a closing handshake is a transport failure and still cleans up 直接断开 TCP 属于传输故障且仍须清理会话
#[tokio::test]
async fn websocket_abrupt_disconnect_cleans_session() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (client, _) = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap();
    event(&mut events).await;
    drop(client);
    assert!(matches!(
        event(&mut events).await,
        SessionEvent::Disconnected {
            cause: DisconnectCause::TransportError { .. },
            ..
        }
    ));
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    server.shutdown().await;
}

// Close frames queued directly by a handler also participate in the closing handshake 处理器直接入队的 Close 帧也参与关闭握手
#[tokio::test]
async fn websocket_handler_close_preserves_server_reason() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, _) = tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/ws")))
        .await
        .unwrap()
        .unwrap();
    event(&mut events).await;
    client.send(Message::Text("close".into())).await.unwrap();
    let close = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if frame.reason == "handler done"));
    client.flush().await.unwrap();
    assert!(
        matches!(event(&mut events).await, SessionEvent::Disconnected { cause: DisconnectCause::ServerRequested { reason }, .. } if reason == "handler done")
    );
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    drop(client);
    server.shutdown().await;
}

// A readiness change after preflight closes an upgraded socket with a retryable code 预检后的就绪变化应以可重试关闭码关闭已升级 socket
#[tokio::test]
async fn websocket_readiness_race_sends_close_after_upgrade() {
    let server = TestServer::start().await;
    let mut events = server.wing.subscribe_session_events();
    let (mut client, response) =
        tokio::time::timeout(TEST_TIMEOUT, connect_async(server.url("/racing")))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(response.status().as_u16(), 101);
    let close = tokio::time::timeout(TEST_TIMEOUT, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1013));
    client.flush().await.unwrap();
    assert_eq!(server.wing.connection_count().unwrap(), 0);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    drop(client);
    server.shutdown().await;
}
